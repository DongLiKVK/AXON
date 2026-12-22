//! Comprehensive deterministic unit tests for `axon-core`.

use axon_core::{
    ApplyOutcome, BudgetUnitSpec, CheckpointData, Command, CoreError, DeliveryStatus,
    ExecutionStatus, KernelState, MergeStatus, SCHEMA_VERSION, VerificationStatus, replay_events,
};

fn demo_spec() -> Vec<BudgetUnitSpec> {
    vec![BudgetUnitSpec {
        unit: "demo_logical_units".into(),
        is_real_currency: false,
        initial: 100,
    }]
}

fn apply_cmd(
    state: &KernelState,
    seq_tag: &str,
    ts: u64,
    cmd: Command,
) -> (KernelState, Vec<axon_core::EventEnvelope>) {
    let out = state
        .transition(cmd, "run_1", seq_tag, None, ts)
        .expect("command should succeed");
    (out.state, out.events)
}

#[test]
fn retry_happy_path_and_idempotent_event_replay() {
    let mut all_events = Vec::new();
    let s = KernelState::new_empty();
    let (s, e) = apply_cmd(
        &s,
        "ev",
        1,
        Command::InitializeRun {
            budgets: demo_spec(),
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "task-1".into(),
            title: "Fix calculator".into(),
        },
    );
    all_events.extend(e);

    // Attempt 1: reserve 30, execute ok, verify fails, settle 12 -> available 88, settled 12, reserved 0
    let (s, e) = apply_cmd(
        &s,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "res-1".into(),
            task_id: "task-1".into(),
            unit: "demo_logical_units".into(),
            amount: 30,
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        4,
        Command::DispatchAttempt {
            task_id: "task-1".into(),
            attempt_id: "att-1".into(),
            reservation_id: "res-1".into(),
            baseline_commit: "abc111".into(),
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        5,
        Command::FinishExecution {
            task_id: "task-1".into(),
            attempt_id: "att-1".into(),
            status: ExecutionStatus::Succeeded,
            summary: "candidate 1 written".into(),
        },
    );
    all_events.extend(e);
    // Execution succeeded MUST NOT imply verification passed.
    assert_eq!(
        s.tasks["task-1"].four_state.verification_status,
        VerificationStatus::NotRun
    );
    let (s, e) = apply_cmd(
        &s,
        "ev",
        6,
        Command::RecordVerification {
            task_id: "task-1".into(),
            attempt_id: "att-1".into(),
            status: VerificationStatus::Failed,
            exit_code: Some(1),
            tests_run: 2,
            tests_failed: 1,
            summary: "assertion failed".into(),
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        7,
        Command::SettleBudget {
            reservation_id: "res-1".into(),
            actual_amount: 12,
            note: Some("attempt 1 cost".into()),
        },
    );
    all_events.extend(e);
    let cp = s.create_checkpoint(7).unwrap();

    // Attempt 2: reserve 40, execute ok, verify pass, baseline clean, merge, re-verify pass, deliver, settle 25
    let (s, e) = apply_cmd(
        &s,
        "ev",
        8,
        Command::ReserveBudget {
            reservation_id: "res-2".into(),
            task_id: "task-1".into(),
            unit: "demo_logical_units".into(),
            amount: 40,
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        9,
        Command::DispatchAttempt {
            task_id: "task-1".into(),
            attempt_id: "att-2".into(),
            reservation_id: "res-2".into(),
            baseline_commit: "abc111".into(),
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        10,
        Command::FinishExecution {
            task_id: "task-1".into(),
            attempt_id: "att-2".into(),
            status: ExecutionStatus::Succeeded,
            summary: "candidate 2 written".into(),
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        11,
        Command::RecordVerification {
            task_id: "task-1".into(),
            attempt_id: "att-2".into(),
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 2,
            tests_failed: 0,
            summary: "all tests passed".into(),
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        12,
        Command::RecordBaselineCheck {
            task_id: "task-1".into(),
            attempt_id: "att-2".into(),
            observed_commit: "abc111".into(),
            clean: true,
            reason: None,
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        13,
        Command::RecordMerge {
            task_id: "task-1".into(),
            attempt_id: "att-2".into(),
            status: MergeStatus::Applied,
            merged_commit: Some("def222".into()),
            patch_path: None,
            diagnostic: None,
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        14,
        Command::RecordPostMergeVerification {
            task_id: "task-1".into(),
            attempt_id: "att-2".into(),
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 2,
            tests_failed: 0,
            summary: "post-merge green".into(),
        },
    );
    all_events.extend(e);
    let (s, e) = apply_cmd(
        &s,
        "ev",
        15,
        Command::RecordDelivery {
            task_id: "task-1".into(),
            attempt_id: "att-2".into(),
        },
    );
    all_events.extend(e);
    let (s, settle2_events) = apply_cmd(
        &s,
        "ev",
        16,
        Command::SettleBudget {
            reservation_id: "res-2".into(),
            actual_amount: 25,
            note: Some("attempt 2 cost".into()),
        },
    );
    all_events.extend(settle2_events.clone());

    let acct = &s.budgets["demo_logical_units"];
    assert_eq!(acct.available, 63);
    assert_eq!(acct.settled, 37);
    assert_eq!(acct.reserved, 0);
    assert_eq!(
        s.tasks["task-1"].four_state.delivery_status,
        DeliveryStatus::Delivered
    );
    assert_eq!(s.tasks["task-1"].attempt_count, 2);

    // Replaying identical settlement event must be ignored with zero balance drift.
    let mut replayed_once = s.clone();
    assert_eq!(
        replayed_once.apply_envelope(&settle2_events[0]).unwrap(),
        ApplyOutcome::DuplicateIgnored
    );
    assert_eq!(replayed_once, s);

    // Full replay == checkpoint + tail replay
    let full = replay_events(None, &all_events).unwrap();
    let tail: Vec<_> = all_events
        .iter()
        .filter(|ev| ev.seq > cp.last_seq)
        .cloned()
        .collect();
    let from_cp = replay_events(Some(&cp), &tail).unwrap();
    assert_eq!(full, s);
    assert_eq!(from_cp, s);
    assert_eq!(full.state_hash().unwrap(), from_cp.state_hash().unwrap());
}

#[test]
fn illegal_transitions_are_rejected() {
    let s = KernelState::new_empty();
    let (s, _) = apply_cmd(
        &s,
        "ev",
        1,
        Command::InitializeRun {
            budgets: demo_spec(),
        },
    );
    let (s, _) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "t1".into(),
            title: "Task".into(),
        },
    );

    // Dispatch without reservation
    assert!(matches!(
        s.transition(
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                reservation_id: "r1".into(),
                baseline_commit: "c0".into(),
            },
            "run_1",
            "ev",
            None,
            3
        ),
        Err(CoreError::InvalidTransition { .. })
    ));

    let (s, _) = apply_cmd(
        &s,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "r1".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 20,
        },
    );
    let (s, _) = apply_cmd(
        &s,
        "ev",
        4,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            reservation_id: "r1".into(),
            baseline_commit: "c0".into(),
        },
    );
    let (s, _) = apply_cmd(
        &s,
        "ev",
        5,
        Command::FinishExecution {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            status: ExecutionStatus::Succeeded,
            summary: "ok".into(),
        },
    );

    // Cannot merge before verification passed
    assert!(matches!(
        s.transition(
            Command::RecordMerge {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: MergeStatus::Applied,
                merged_commit: Some("c1".into()),
                patch_path: None,
                diagnostic: None,
            },
            "run_1",
            "ev",
            None,
            6
        ),
        Err(CoreError::InvalidTransition { .. })
    ));

    let (s, _) = apply_cmd(
        &s,
        "ev",
        6,
        Command::RecordVerification {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 1,
            tests_failed: 0,
            summary: "ok".into(),
        },
    );
    // Cannot deliver without baseline check, merge, and post-merge verify
    assert!(matches!(
        s.transition(
            Command::RecordDelivery {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
            },
            "run_1",
            "ev",
            None,
            7
        ),
        Err(CoreError::InvalidTransition { .. })
    ));

    // Baseline drift blocks delivery and rejects Applied merge
    let (s_drift, _) = apply_cmd(
        &s,
        "ev",
        7,
        Command::RecordBaselineCheck {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            observed_commit: "c999".into(),
            clean: false,
            reason: Some("HEAD moved".into()),
        },
    );
    assert_eq!(
        s_drift.tasks["t1"].four_state.merge_status,
        MergeStatus::Drifted
    );
    assert_eq!(
        s_drift.tasks["t1"].four_state.delivery_status,
        DeliveryStatus::Blocked
    );
    assert!(matches!(
        s_drift.transition(
            Command::RecordMerge {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: MergeStatus::Applied,
                merged_commit: Some("c1".into()),
                patch_path: None,
                diagnostic: None,
            },
            "run_1",
            "ev",
            None,
            8
        ),
        Err(CoreError::InvalidTransition { .. })
    ));
}

#[test]
fn budget_units_unknown_reconcile_overrun_overflow_and_double_release() {
    let budgets = vec![
        BudgetUnitSpec {
            unit: "demo_logical_units".into(),
            is_real_currency: false,
            initial: 50,
        },
        BudgetUnitSpec {
            unit: "usd_micros".into(),
            is_real_currency: true,
            initial: u64::MAX,
        },
    ];
    let s = KernelState::new_empty();
    let (s, _) = apply_cmd(&s, "ev", 1, Command::InitializeRun { budgets });
    let (s, _) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "t1".into(),
            title: "t".into(),
        },
    );

    // Over-reservation rejected
    assert!(matches!(
        s.transition(
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 51,
            },
            "run_1",
            "ev",
            None,
            3
        ),
        Err(CoreError::InsufficientBudget { .. })
    ));

    // Zero reserve rejected
    assert!(matches!(
        s.transition(
            Command::ReserveBudget {
                reservation_id: "r0".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 0,
            },
            "run_1",
            "ev",
            None,
            3
        ),
        Err(CoreError::InvalidAmount { .. })
    ));

    // Reserve 30, mark unknown -> stays reserved, NOT zero-cost, blocks new dispatch & cancel
    let (s, _) = apply_cmd(
        &s,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "r1".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 30,
        },
    );
    let (s, _) = apply_cmd(
        &s,
        "ev",
        4,
        Command::MarkBudgetUnknown {
            reservation_id: "r1".into(),
            reason: "provider timeout after request sent".into(),
        },
    );
    let acct = &s.budgets["demo_logical_units"];
    assert_eq!(acct.available, 20);
    assert_eq!(acct.reserved, 30);
    assert_eq!(acct.settled, 0);
    assert_eq!(acct.unknown_pending_count, 1);
    assert_eq!(acct.unknown_held, 30);
    // usd_micros untouched
    assert_eq!(s.budgets["usd_micros"].available, u64::MAX);

    // Cannot reserve again or cancel while unknown pending
    assert!(
        s.transition(
            Command::ReserveBudget {
                reservation_id: "r2".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 5,
            },
            "run_1",
            "ev",
            None,
            5
        )
        .is_err()
    );
    assert!(
        s.transition(
            Command::CancelTask {
                task_id: "t1".into(),
                reason: "abort".into(),
            },
            "run_1",
            "ev",
            None,
            5
        )
        .is_err()
    );

    // Reconcile with budget overrun > total available+held rejected
    assert!(matches!(
        s.transition(
            Command::ReconcileBudgetUnknown {
                reservation_id: "r1".into(),
                actual_amount: 51,
                note: None,
            },
            "run_1",
            "ev",
            None,
            5
        ),
        Err(CoreError::BudgetOverrun { .. })
    ));

    // Reconcile with actual 18 -> refund 12, available 32, settled 18, reserved 0
    let (s, _) = apply_cmd(
        &s,
        "ev",
        5,
        Command::ReconcileBudgetUnknown {
            reservation_id: "r1".into(),
            actual_amount: 18,
            note: Some("invoice reconciled".into()),
        },
    );
    let acct = &s.budgets["demo_logical_units"];
    assert_eq!(acct.available, 32);
    assert_eq!(acct.reserved, 0);
    assert_eq!(acct.settled, 18);
    assert_eq!(acct.unknown_pending_count, 0);
    assert_eq!(acct.unknown_held, 0);

    // Release on settled reservation rejected (double-release guard)
    assert!(matches!(
        s.transition(
            Command::ReleaseBudget {
                reservation_id: "r1".into(),
                reason: "dup".into(),
            },
            "run_1",
            "ev",
            None,
            6
        ),
        Err(CoreError::ReservationNotActive { .. })
    ));
}

#[test]
fn corrupted_incompatible_checkpoint_and_out_of_order_events_rejected() {
    let s = KernelState::new_empty();
    let (s, e1) = apply_cmd(
        &s,
        "ev",
        1,
        Command::InitializeRun {
            budgets: demo_spec(),
        },
    );
    let (s, e2) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "t1".into(),
            title: "t".into(),
        },
    );

    // Out-of-order event
    assert!(matches!(
        replay_events(None, &e2),
        Err(CoreError::OutOfOrderSequence {
            expected: 1,
            actual: 2,
            ..
        })
    ));

    // Conflicting duplicate event
    let mut bad_dup = e1[0].clone();
    bad_dup.event_id = "different-id".into();
    let mut seq = e1.clone();
    seq.push(bad_dup);
    assert!(matches!(
        replay_events(None, &seq),
        Err(CoreError::SequenceConflict { seq: 1, .. })
    ));

    // Incompatible schema version checkpoint
    let mut cp: CheckpointData = s.create_checkpoint(2).unwrap();
    cp.schema_version = SCHEMA_VERSION + 1;
    assert!(matches!(
        replay_events(Some(&cp), &[]),
        Err(CoreError::IncompatibleSchemaVersion { .. })
    ));

    // Corrupted digest checkpoint
    let mut cp_bad = s.create_checkpoint(2).unwrap();
    cp_bad.state_json.push(' ');
    assert!(matches!(
        replay_events(Some(&cp_bad), &[]),
        Err(CoreError::CorruptedCheckpoint { .. })
    ));
}

#[test]
fn adopted_adversarial_counterexamples_ec1_ec3_ec4_ec8() {
    let s = KernelState::new_empty();
    let (s, _) = apply_cmd(
        &s,
        "ev",
        1,
        Command::InitializeRun {
            budgets: demo_spec(),
        },
    );
    let (s, _) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "t1".into(),
            title: "Adversarial".into(),
        },
    );

    // EC-1: Repeated mark_unknown on same reservation must be rejected and never double-count.
    let (s_unk, _) = apply_cmd(
        &s,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "r-unk".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 100,
        },
    );
    let (s_unk, _) = apply_cmd(
        &s_unk,
        "ev",
        4,
        Command::MarkBudgetUnknown {
            reservation_id: "r-unk".into(),
            reason: "timeout".into(),
        },
    );
    assert!(matches!(
        s_unk.transition(
            Command::MarkBudgetUnknown {
                reservation_id: "r-unk".into(),
                reason: "timeout again".into(),
            },
            "run_1",
            "ev",
            None,
            5
        ),
        Err(CoreError::ReservationNotActive { .. })
    ));
    assert_eq!(s_unk.budgets["demo_logical_units"].unknown_pending_count, 1);
    assert_eq!(s_unk.budgets["demo_logical_units"].unknown_held, 100);
    // Reconcile 60 refunds 40 cleanly.
    let (s_rec, _) = apply_cmd(
        &s_unk,
        "ev",
        5,
        Command::ReconcileBudgetUnknown {
            reservation_id: "r-unk".into(),
            actual_amount: 60,
            note: None,
        },
    );
    let acct = &s_rec.budgets["demo_logical_units"];
    assert_eq!((acct.available, acct.reserved, acct.settled), (40, 0, 60));
    assert_eq!((acct.unknown_pending_count, acct.unknown_held), (0, 0));

    // EC-3: Overrun atomicity + exact boundary actual == held + available.
    let (s_ov, _) = apply_cmd(
        &s,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "r-ov".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 70,
        },
    );
    assert!(matches!(
        s_ov.transition(
            Command::SettleBudget {
                reservation_id: "r-ov".into(),
                actual_amount: 120,
                note: None,
            },
            "run_1",
            "ev",
            None,
            4
        ),
        Err(CoreError::BudgetOverrun { .. })
    ));
    // Prior state unchanged.
    assert_eq!(s_ov.budgets["demo_logical_units"].available, 30);
    assert_eq!(s_ov.budgets["demo_logical_units"].reserved, 70);
    // Exact boundary actual == 100 succeeds leaving available=0.
    let (s_exact, _) = apply_cmd(
        &s_ov,
        "ev",
        4,
        Command::SettleBudget {
            reservation_id: "r-ov".into(),
            actual_amount: 100,
            note: None,
        },
    );
    let a = &s_exact.budgets["demo_logical_units"];
    assert_eq!((a.available, a.reserved, a.settled), (0, 0, 100));

    // EC-4 & EC-8: Cancel after settle must NOT refund settled funds; release after settle rejected.
    let (s_set, _) = apply_cmd(
        &s_ov,
        "ev",
        4,
        Command::SettleBudget {
            reservation_id: "r-ov".into(),
            actual_amount: 60,
            note: None,
        },
    );
    assert!(matches!(
        s_set.transition(
            Command::ReleaseBudget {
                reservation_id: "r-ov".into(),
                reason: "rollback".into(),
            },
            "run_1",
            "ev",
            None,
            5
        ),
        Err(CoreError::ReservationNotActive { .. })
    ));
    let (s_can, _) = apply_cmd(
        &s_set,
        "ev",
        5,
        Command::CancelTask {
            task_id: "t1".into(),
            reason: "late cancel".into(),
        },
    );
    let a = &s_can.budgets["demo_logical_units"];
    assert_eq!((a.available, a.reserved, a.settled), (40, 0, 60));
}

#[test]
fn p0_2_cancel_before_vs_after_dispatch_unknown_reconcile_late_response_and_dup_cancel() {
    use axon_core::{Effect, TaskPhase};

    let s = KernelState::new_empty();
    let (s, _) = apply_cmd(
        &s,
        "ev",
        1,
        Command::InitializeRun {
            budgets: demo_spec(),
        },
    );

    // 1. Pre-dispatch cancel releases 100% of reservation and moves to Cancelled.
    let (s_pre, _) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "t-pre".into(),
            title: "Pre-dispatch cancel".into(),
        },
    );
    let (s_pre, _) = apply_cmd(
        &s_pre,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "r-pre".into(),
            task_id: "t-pre".into(),
            unit: "demo_logical_units".into(),
            amount: 40,
        },
    );
    let out_pre = s_pre
        .transition(
            Command::CancelTask {
                task_id: "t-pre".into(),
                reason: "cancelled before dispatch".into(),
            },
            "run_1",
            "ev",
            None,
            4,
        )
        .unwrap();
    assert!(out_pre.effects.is_empty());
    let acct = &out_pre.state.budgets["demo_logical_units"];
    assert_eq!((acct.available, acct.reserved, acct.settled), (100, 0, 0));
    assert_eq!((acct.unknown_pending_count, acct.unknown_held), (0, 0));
    assert_eq!(out_pre.state.tasks["t-pre"].phase, TaskPhase::Cancelled);

    // 2. Post-dispatch cancel while Running keeps frozen hold, syncs attempt & task status,
    //    enters ReconciliationPending, rejects duplicate cancel & late responses, and settles once.
    let (s_run, _) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "t-post".into(),
            title: "Post-dispatch cancel".into(),
        },
    );
    let (s_run, _) = apply_cmd(
        &s_run,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "r-post".into(),
            task_id: "t-post".into(),
            unit: "demo_logical_units".into(),
            amount: 100,
        },
    );
    let (s_run, _) = apply_cmd(
        &s_run,
        "ev",
        4,
        Command::DispatchAttempt {
            task_id: "t-post".into(),
            attempt_id: "a-post".into(),
            reservation_id: "r-post".into(),
            baseline_commit: "abc123".into(),
        },
    );
    let out_cancel = s_run
        .transition(
            Command::CancelTask {
                task_id: "t-post".into(),
                reason: "no usage response yet".into(),
            },
            "run_1",
            "ev",
            None,
            5,
        )
        .unwrap();
    assert!(out_cancel.effects.iter().any(|e| matches!(
        e,
        Effect::AwaitReconciliation {
            held_amount: 100,
            ..
        }
    )));
    let s_hold = out_cancel.state;
    let b = &s_hold.budgets["demo_logical_units"];
    assert_eq!((b.available, b.reserved, b.settled), (0, 100, 0));
    assert_eq!((b.unknown_pending_count, b.unknown_held), (1, 100));
    assert_eq!(
        s_hold.tasks["t-post"].phase,
        TaskPhase::ReconciliationPending
    );
    assert!(s_hold.tasks["t-post"].cancel_requested);
    assert_eq!(
        s_hold.tasks["t-post"].four_state.execution_status,
        ExecutionStatus::Cancelled
    );
    assert_eq!(
        s_hold.attempts["a-post"].execution_status,
        ExecutionStatus::Cancelled
    );

    // Duplicate cancel and all late execution/verification/budget actions must fail.
    for cmd in [
        Command::CancelTask {
            task_id: "t-post".into(),
            reason: "dup cancel".into(),
        },
        Command::FinishExecution {
            task_id: "t-post".into(),
            attempt_id: "a-post".into(),
            status: ExecutionStatus::Succeeded,
            summary: "late response".into(),
        },
        Command::RecordVerification {
            task_id: "t-post".into(),
            attempt_id: "a-post".into(),
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 1,
            tests_failed: 0,
            summary: "late verify".into(),
        },
        Command::ReleaseBudget {
            reservation_id: "r-post".into(),
            reason: "premature release".into(),
        },
        Command::SettleBudget {
            reservation_id: "r-post".into(),
            actual_amount: 10,
            note: None,
        },
        Command::ReserveBudget {
            reservation_id: "r-new".into(),
            task_id: "t-post".into(),
            unit: "demo_logical_units".into(),
            amount: 1,
        },
        Command::DispatchAttempt {
            task_id: "t-post".into(),
            attempt_id: "a-new".into(),
            reservation_id: "r-post".into(),
            baseline_commit: "abc123".into(),
        },
    ] {
        assert!(
            s_hold
                .transition(cmd.clone(), "run_1", "ev", None, 6)
                .is_err(),
            "expected command to be rejected during ReconciliationPending: {cmd:?}"
        );
    }

    // Reconcile non-zero actual cost (27) once -> avail 73, settled 27, phase Cancelled.
    let (s_rec, _) = apply_cmd(
        &s_hold,
        "ev",
        7,
        Command::ReconcileBudgetUnknown {
            reservation_id: "r-post".into(),
            actual_amount: 27,
            note: Some("confirmed invoice".into()),
        },
    );
    let b = &s_rec.budgets["demo_logical_units"];
    assert_eq!((b.available, b.reserved, b.settled), (73, 0, 27));
    assert_eq!((b.unknown_pending_count, b.unknown_held), (0, 0));
    assert_eq!(s_rec.tasks["t-post"].phase, TaskPhase::Cancelled);

    // Duplicate cancel/reconcile/settle/release after reconciliation must fail.
    for cmd in [
        Command::CancelTask {
            task_id: "t-post".into(),
            reason: "cancel after reconcile".into(),
        },
        Command::ReconcileBudgetUnknown {
            reservation_id: "r-post".into(),
            actual_amount: 0,
            note: None,
        },
        Command::SettleBudget {
            reservation_id: "r-post".into(),
            actual_amount: 0,
            note: None,
        },
        Command::ReleaseBudget {
            reservation_id: "r-post".into(),
            reason: "release after reconcile".into(),
        },
    ] {
        assert!(
            s_rec
                .transition(cmd.clone(), "run_1", "ev", None, 8)
                .is_err(),
            "expected command to be rejected after reconcile: {cmd:?}"
        );
    }

    // Reconcile with zero confirmed cost refunds 100 and still ends in Cancelled.
    let (s_rec0, _) = apply_cmd(
        &s_hold,
        "ev",
        7,
        Command::ReconcileBudgetUnknown {
            reservation_id: "r-post".into(),
            actual_amount: 0,
            note: Some("provider confirmed zero charge".into()),
        },
    );
    let b0 = &s_rec0.budgets["demo_logical_units"];
    assert_eq!((b0.available, b0.reserved, b0.settled), (100, 0, 0));
    assert_eq!(s_rec0.tasks["t-post"].phase, TaskPhase::Cancelled);

    // 3. Post-dispatch cancel while in Merging (after Verification Passed) preserves FourState invariants.
    let (s_m, _) = apply_cmd(
        &s_run,
        "ev",
        5,
        Command::FinishExecution {
            task_id: "t-post".into(),
            attempt_id: "a-post".into(),
            status: ExecutionStatus::Succeeded,
            summary: "ok".into(),
        },
    );
    let (s_m, _) = apply_cmd(
        &s_m,
        "ev",
        6,
        Command::RecordVerification {
            task_id: "t-post".into(),
            attempt_id: "a-post".into(),
            status: VerificationStatus::Passed,
            exit_code: Some(0),
            tests_run: 2,
            tests_failed: 0,
            summary: "passed".into(),
        },
    );
    let (s_m_hold, _) = apply_cmd(
        &s_m,
        "ev",
        7,
        Command::CancelTask {
            task_id: "t-post".into(),
            reason: "user cancelled before merge".into(),
        },
    );
    assert_eq!(
        s_m_hold.tasks["t-post"].phase,
        TaskPhase::ReconciliationPending
    );
    assert_eq!(s_m_hold.budgets["demo_logical_units"].unknown_held, 100);
    assert_eq!(
        s_m_hold.tasks["t-post"].four_state.execution_status,
        ExecutionStatus::Succeeded
    );
    assert_eq!(
        s_m_hold.tasks["t-post"].four_state.verification_status,
        VerificationStatus::Passed
    );
    let (s_m_rec, _) = apply_cmd(
        &s_m_hold,
        "ev",
        8,
        Command::ReconcileBudgetUnknown {
            reservation_id: "r-post".into(),
            actual_amount: 15,
            note: None,
        },
    );
    assert_eq!(s_m_rec.tasks["t-post"].phase, TaskPhase::Cancelled);
    assert_eq!(s_m_rec.budgets["demo_logical_units"].settled, 15);
}

#[test]
fn p0_3_cannot_release_or_double_dispatch_while_running_but_normal_retry_works() {
    use axon_core::TaskPhase;

    let s = KernelState::new_empty();
    let (s, _) = apply_cmd(
        &s,
        "ev",
        1,
        Command::InitializeRun {
            budgets: demo_spec(),
        },
    );
    let (s, _) = apply_cmd(
        &s,
        "ev",
        2,
        Command::CreateTask {
            task_id: "t1".into(),
            title: "Single running attempt".into(),
        },
    );
    let (s, _) = apply_cmd(
        &s,
        "ev",
        3,
        Command::ReserveBudget {
            reservation_id: "r1".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 100,
        },
    );
    let (s_run, _) = apply_cmd(
        &s,
        "ev",
        4,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "a1".into(),
            reservation_id: "r1".into(),
            baseline_commit: "base1".into(),
        },
    );

    // While running: release, settle, second reserve, and second dispatch MUST all fail.
    for cmd in [
        Command::ReleaseBudget {
            reservation_id: "r1".into(),
            reason: "worker still running".into(),
        },
        Command::SettleBudget {
            reservation_id: "r1".into(),
            actual_amount: 10,
            note: None,
        },
        Command::ReserveBudget {
            reservation_id: "r2".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 10,
        },
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "a2".into(),
            reservation_id: "r1".into(),
            baseline_commit: "base1".into(),
        },
    ] {
        assert!(
            s_run
                .transition(cmd.clone(), "run_1", "ev", None, 5)
                .is_err(),
            "expected command rejected while attempt running: {cmd:?}"
        );
    }

    // MarkBudgetUnknown stops the running attempt cleanly, and after reconciliation retry works.
    let (s_unk, _) = apply_cmd(
        &s_run,
        "ev",
        5,
        Command::MarkBudgetUnknown {
            reservation_id: "r1".into(),
            reason: "provider disconnect".into(),
        },
    );
    assert_eq!(
        s_unk.attempts["a1"].execution_status,
        ExecutionStatus::Failed
    );
    assert_eq!(s_unk.tasks["t1"].phase, TaskPhase::ReconciliationPending);
    assert_eq!(s_unk.budgets["demo_logical_units"].unknown_held, 100);
    let (s_after_rec, _) = apply_cmd(
        &s_unk,
        "ev",
        6,
        Command::ReconcileBudgetUnknown {
            reservation_id: "r1".into(),
            actual_amount: 20,
            note: None,
        },
    );
    assert_eq!(s_after_rec.tasks["t1"].phase, TaskPhase::Failed);
    let (s_retry_res, _) = apply_cmd(
        &s_after_rec,
        "ev",
        7,
        Command::ReserveBudget {
            reservation_id: "r2".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 40,
        },
    );
    // Undispatched retry reservation can still be released and returns task to Failed (since attempt_count==1).
    let (s_rel, _) = apply_cmd(
        &s_retry_res,
        "ev",
        8,
        Command::ReleaseBudget {
            reservation_id: "r2".into(),
            reason: "operator pause".into(),
        },
    );
    assert_eq!(s_rel.tasks["t1"].phase, TaskPhase::Failed);
    // Normal retry succeeds and delivers cleanly.
    let (s_r3, _) = apply_cmd(
        &s_rel,
        "ev",
        9,
        Command::ReserveBudget {
            reservation_id: "r3".into(),
            task_id: "t1".into(),
            unit: "demo_logical_units".into(),
            amount: 40,
        },
    );
    let (s_d2, _) = apply_cmd(
        &s_r3,
        "ev",
        10,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "a2".into(),
            reservation_id: "r3".into(),
            baseline_commit: "base1".into(),
        },
    );
    assert_eq!(s_d2.tasks["t1"].attempt_count, 2);
    assert_eq!(s_d2.budgets["demo_logical_units"].reserved, 40);
    assert_eq!(s_d2.budgets["demo_logical_units"].settled, 20);
}
