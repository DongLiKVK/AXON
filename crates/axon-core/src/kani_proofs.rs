//! Kani and cargo test compile the same functions. Only the source of inputs differs.
#[cfg(kani)]
use crate as api;
#[cfg(not(kani))]
use axon_core as api;

use api::{
    DeliveryStatus, ExecutionStatus, FourState, MergeStatus, TaskPhase, VerificationStatus,
    budget::{BudgetBalances, BudgetOpError, SettlementHold, decide_settlement},
    path::validate_owned_path_bytes,
    state::{
        EnvelopeSequenceDecision, EnvelopeSequenceRejection, check_baseline_check_preconditions,
        check_delivery_preconditions, check_execution_finish_preconditions,
        check_mark_unknown_preconditions, check_merge_preconditions,
        check_post_merge_preconditions, check_verification_preconditions,
        classify_envelope_sequence_pure,
    },
};

#[cfg(not(kani))]
use api::{
    ApplyOutcome, BudgetAccount, BudgetUnitSpec, Command, CoreError, EventEnvelope, EventPayload,
    KernelState, path::normalize_owned_path, replay_events, state::classify_envelope_sequence,
};

// The integration test also supplies nonzero, boundary and failing cases below.
#[cfg(not(kani))]
mod kani {
    pub fn any<T: Default>() -> T {
        T::default()
    }
}

fn expect_ok<T, E>(res: Result<T, E>) -> T {
    match res {
        Ok(v) => v,
        Err(_) => panic!("expected Ok"),
    }
}

fn check_balances(b: &BudgetBalances, initial: u64) {
    assert!(b.initial == initial);
    // A wide oracle cannot wrap even if all three balances are u64::MAX.
    assert!(
        u128::from(b.available) + u128::from(b.reserved) + u128::from(b.settled)
            == u128::from(initial)
    );
    assert!(b.unknown_held <= b.reserved);
    if b.unknown_pending_count == 0 {
        assert!(b.unknown_held == 0);
    }
    if initial <= i64::MAX as u64 {
        assert!(i64::try_from(b.available).is_ok());
        assert!(i64::try_from(b.settled).is_ok());
        assert!(i64::try_from(b.reserved).is_ok());
    }
    expect_ok(b.verify_conservation());
}

fn decision(reserved: u64, available: u64, actual: u64) {
    let wide = u128::from(reserved) + u128::from(available);
    let result = decide_settlement(reserved, available, Ok(actual));
    if u128::from(actual) > wide {
        assert!(matches!(
            result,
            Err(SettlementHold::Overrun {
                actual: got_actual,
                capacity,
            }) if got_actual == actual && capacity == wide as u64
        ));
    } else {
        assert!(matches!(result, Ok(got_actual) if got_actual == actual));
        assert!(u128::from(actual.saturating_sub(reserved)) <= u128::from(available));
    }
    match decide_settlement(reserved, available, Err("?")) {
        Err(SettlementHold::Unknown(reason)) => {
            assert!(reason.len() == 1 && reason.as_bytes()[0] == b'?');
        }
        _ => panic!("expected SettlementHold::Unknown"),
    }
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), test)]
fn proof_decide_settlement_conservation_and_bounds() {
    decision(kani::any::<u64>(), kani::any::<u64>(), kani::any::<u64>());
}

fn path(bytes: &[u8]) {
    assert!(bytes.len() <= 6);
    if let Ok(start) = validate_owned_path_bytes(bytes) {
        assert!(start < bytes.len());
        let n = bytes.len() - start;
        let mut norm = [0u8; 6];
        let mut idx = 0;
        while idx < n {
            let b = bytes[start + idx];
            norm[idx] = if b == b'\\' { b'/' } else { b };
            idx += 1;
        }
        let norm = &norm[..n];
        assert!(!norm.is_empty());
        assert!(norm[0] != b'/');
        assert!(norm[n - 1] != b'/');
        assert!(!(n >= 2 && norm[0].is_ascii_alphabetic() && norm[1] == b':'));

        let mut i = 0;
        while i < n {
            let b = norm[i];
            assert!(b != b'\\');
            assert!(b >= 0x20 && b != 0x7F);
            assert!(!(b == 0xC2 && i + 1 < n && (0x80..=0x9F).contains(&norm[i + 1])));
            i += 1;
        }

        let mut seg_start = 0;
        let mut pos = 0;
        while pos <= n {
            if pos == n || norm[pos] == b'/' {
                let seg = &norm[seg_start..pos];
                assert!(!seg.is_empty());
                assert!(seg != b".");
                assert!(seg != b"..");
                assert!(seg[seg.len() - 1] != b'.');
                assert!(seg[seg.len() - 1] != b' ');
                let is_dot_git = seg.len() == 4
                    && seg[0] == b'.'
                    && seg[1].eq_ignore_ascii_case(&b'G')
                    && seg[2].eq_ignore_ascii_case(&b'I')
                    && seg[3].eq_ignore_ascii_case(&b'T');
                assert!(!is_dot_git);
                seg_start = pos + 1;
            }
            pos += 1;
        }
    }
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(kani, kani::unwind(10))]
#[cfg_attr(not(kani), test)]
fn proof_validate_relative_path_never_panics_and_rejects_traversal() {
    let bytes = kani::any::<[u8; 6]>();
    let len = usize::from(kani::any::<u8>() % 7);
    path(&bytes[..len]);
}

fn ledger(initial: u64, amount: u64, actual: u64, branch: u8) {
    let mut acct = BudgetBalances::new(initial);
    check_balances(&acct, initial);

    let before_reserve = acct;
    let reserve_res = acct.apply_reserve(amount);
    if amount == 0 || amount > initial {
        assert!(reserve_res.is_err());
        assert!(acct == before_reserve);
        check_balances(&acct, initial);
        return;
    }
    expect_ok(reserve_res);
    assert!(acct.reserved == amount);
    check_balances(&acct, initial);

    let (before_settle, result) = match branch % 3 {
        0 => {
            let snap = acct;
            let res = acct.apply_settle(amount, actual);
            (snap, res)
        }
        1 => {
            expect_ok(acct.apply_release(amount));
            assert!(acct.available == initial);
            check_balances(&acct, initial);
            return;
        }
        _ => {
            expect_ok(acct.apply_mark_unknown(amount));
            assert!(acct.unknown_held == amount);
            check_balances(&acct, initial);
            let snap = acct;
            let res = acct.apply_reconcile_unknown(amount, actual);
            (snap, res)
        }
    };

    if actual > initial {
        assert!(matches!(result, Err(BudgetOpError::BudgetOverrun { .. })));
        assert!(acct == before_settle);
        check_balances(&acct, initial);
    } else {
        expect_ok(result);
        check_balances(&acct, initial);
        assert!(
            (
                acct.available,
                acct.settled,
                acct.reserved,
                acct.unknown_pending_count
            ) == (initial - actual, actual, 0, 0)
        );
    }
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), test)]
fn proof_budget_ledger_conservation_across_transitions() {
    ledger(kani::any(), kani::any(), kani::any(), kani::any());
}

fn protected(initial: u64, hold: u64, ordinary: u64, actual: u64) {
    if hold == 0 || hold > initial {
        return;
    }
    let mut acct = BudgetBalances::new(initial);
    expect_ok(acct.apply_reserve(hold));
    expect_ok(acct.apply_mark_unknown(hold));
    check_balances(&acct, initial);

    let spendable = initial - hold;
    let before_ordinary = acct;
    let reserve_res = acct.apply_reserve(ordinary);
    assert!(reserve_res.is_ok() == (ordinary != 0 && ordinary <= spendable));
    if reserve_res.is_err() {
        assert!(acct == before_ordinary);
        check_balances(&acct, initial);
        return;
    }
    assert!(acct.unknown_held == hold);
    assert!(acct.available == spendable - ordinary);
    check_balances(&acct, initial);

    if ordinary < u64::MAX {
        let before_release = acct;
        assert!(acct.apply_release(ordinary + 1).is_err());
        assert!(acct == before_release);
    }

    let before_settle = acct;
    let settled = acct.apply_settle(ordinary, actual);
    assert!(settled.is_ok() == (actual <= spendable));
    if actual <= spendable {
        expect_ok(settled);
        assert!(
            (acct.reserved, acct.available, acct.settled) == (hold, spendable - actual, actual)
        );
    } else {
        assert!(matches!(settled, Err(BudgetOpError::BudgetOverrun { .. })));
        assert!(acct == before_settle);
    }
    assert!((acct.unknown_held, acct.unknown_pending_count) == (hold, 1));
    assert!(acct.settled <= spendable);
    assert!(acct.reserved >= hold);
    check_balances(&acct, initial);
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), test)]
fn proof_unknown_hold_cannot_be_spent_by_subsequent_reserve_or_settle() {
    protected(kani::any(), kani::any(), kani::any(), kani::any());
}

fn map_exec_status(v: u8) -> ExecutionStatus {
    match v % 6 {
        0 => ExecutionStatus::NotStarted,
        1 => ExecutionStatus::Running,
        2 => ExecutionStatus::Succeeded,
        3 => ExecutionStatus::Failed,
        4 => ExecutionStatus::TimedOut,
        _ => ExecutionStatus::Cancelled,
    }
}

fn map_verif_status(v: u8) -> VerificationStatus {
    match v % 3 {
        0 => VerificationStatus::NotRun,
        1 => VerificationStatus::Passed,
        _ => VerificationStatus::Failed,
    }
}

fn map_merge_status(v: u8) -> MergeStatus {
    match v % 7 {
        0 => MergeStatus::Pending,
        1 => MergeStatus::NotApplicable,
        2 => MergeStatus::Applied,
        3 => MergeStatus::Conflict,
        4 => MergeStatus::Drifted,
        5 => MergeStatus::Failed,
        _ => MergeStatus::RolledBack,
    }
}

fn map_delivery_status(v: u8) -> DeliveryStatus {
    match v % 5 {
        0 => DeliveryStatus::Pending,
        1 => DeliveryStatus::Delivered,
        2 => DeliveryStatus::Failed,
        3 => DeliveryStatus::RolledBack,
        _ => DeliveryStatus::Blocked,
    }
}

fn map_opt_bool(v: u8) -> Option<bool> {
    match v % 3 {
        0 => None,
        1 => Some(false),
        _ => Some(true),
    }
}

fn delivery_invariants_check(
    exec_v: u8,
    verif_v: u8,
    merge_v: u8,
    delivery_v: u8,
    baseline_v: u8,
    post_merge_v: u8,
    unknown_pending_reservations: u64,
) {
    let execution_status = map_exec_status(exec_v);
    let verification_status = map_verif_status(verif_v);
    let merge_status = map_merge_status(merge_v);
    let delivery_status = map_delivery_status(delivery_v);
    let baseline_clean = map_opt_bool(baseline_v);
    let post_merge_verified = map_opt_bool(post_merge_v);
    let post_merge_status = match post_merge_verified {
        None => VerificationStatus::NotRun,
        Some(false) => VerificationStatus::Failed,
        Some(true) => VerificationStatus::Passed,
    };

    let all_five = execution_status == ExecutionStatus::Succeeded
        && verification_status == VerificationStatus::Passed
        && baseline_clean == Some(true)
        && merge_status == MergeStatus::Applied
        && post_merge_verified == Some(true);

    let four = FourState {
        execution_status,
        verification_status,
        merge_status,
        delivery_status,
    };
    if delivery_status == DeliveryStatus::Delivered {
        assert!(
            four.check_invariants_static(baseline_clean, post_merge_verified)
                .is_ok()
                == all_five
        );
    }
    assert!(
        check_delivery_preconditions(
            execution_status,
            verification_status,
            baseline_clean,
            merge_status,
            post_merge_status,
            unknown_pending_reservations,
        )
        .is_ok()
            == (all_five && unknown_pending_reservations == 0)
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TraceReservation {
    Active,
    UnknownPending,
    Settled,
}

struct DeliveryTraceState {
    budget: BudgetBalances,
    phase: TaskPhase,
    four_state: FourState,
    baseline_clean: Option<bool>,
    post_merge_status: VerificationStatus,
    post_merge_verified: Option<bool>,
    reservation: TraceReservation,
}

impl DeliveryTraceState {
    fn new_dispatched() -> Self {
        let mut budget = BudgetBalances::new(2);
        expect_ok(budget.apply_reserve(1));
        Self {
            budget,
            phase: TaskPhase::Running,
            four_state: FourState {
                execution_status: ExecutionStatus::Running,
                verification_status: VerificationStatus::NotRun,
                merge_status: MergeStatus::Pending,
                delivery_status: DeliveryStatus::Pending,
            },
            baseline_clean: None,
            post_merge_status: VerificationStatus::NotRun,
            post_merge_verified: None,
            reservation: TraceReservation::Active,
        }
    }

    fn assert_invariants(&self) {
        check_balances(&self.budget, 2);
        expect_ok(
            self.four_state
                .check_invariants_static(self.baseline_clean, self.post_merge_verified),
        );
        if self.four_state.delivery_status == DeliveryStatus::Delivered {
            assert!(self.four_state.execution_status == ExecutionStatus::Succeeded);
            assert!(self.four_state.verification_status == VerificationStatus::Passed);
            assert!(self.baseline_clean == Some(true));
            assert!(self.four_state.merge_status == MergeStatus::Applied);
            assert!(self.post_merge_verified == Some(true));
            assert!(self.budget.unknown_pending_count == 0);
            assert!(self.budget.unknown_held == 0);
        }
    }

    fn apply_op(&mut self, op: u8) {
        let unknown_pending = u64::from(self.reservation == TraceReservation::UnknownPending);
        match op % 12 {
            0 => {
                if check_execution_finish_preconditions(
                    self.phase,
                    self.four_state.execution_status,
                    ExecutionStatus::Succeeded,
                )
                .is_ok()
                {
                    self.four_state.execution_status = ExecutionStatus::Succeeded;
                    self.four_state.verification_status = VerificationStatus::NotRun;
                    self.phase = TaskPhase::Verifying;
                }
            }
            1 => {
                if check_verification_preconditions(
                    self.phase,
                    self.four_state.execution_status,
                    VerificationStatus::Passed,
                    Some(0),
                    1,
                    0,
                )
                .is_ok()
                {
                    self.four_state.verification_status = VerificationStatus::Passed;
                    self.phase = TaskPhase::Merging;
                }
            }
            2 => {
                if check_baseline_check_preconditions(
                    self.phase,
                    self.four_state.verification_status,
                    true,
                    true,
                )
                .is_ok()
                {
                    self.baseline_clean = Some(true);
                }
            }
            3 => {
                if check_merge_preconditions(
                    self.phase,
                    self.four_state.verification_status,
                    self.baseline_clean,
                    self.four_state.merge_status,
                    unknown_pending,
                    MergeStatus::Applied,
                    true,
                )
                .is_ok()
                {
                    self.four_state.merge_status = MergeStatus::Applied;
                    self.phase = TaskPhase::Reverifying;
                }
            }
            4 => {
                if check_merge_preconditions(
                    self.phase,
                    self.four_state.verification_status,
                    self.baseline_clean,
                    self.four_state.merge_status,
                    unknown_pending,
                    MergeStatus::RolledBack,
                    true,
                )
                .is_ok()
                {
                    self.four_state.merge_status = MergeStatus::RolledBack;
                    self.four_state.delivery_status = DeliveryStatus::RolledBack;
                    self.phase = if self.reservation == TraceReservation::UnknownPending {
                        TaskPhase::ReconciliationPending
                    } else {
                        TaskPhase::Failed
                    };
                }
            }
            5 => {
                if check_post_merge_preconditions(
                    self.phase,
                    self.four_state.merge_status,
                    VerificationStatus::Passed,
                    Some(0),
                    1,
                    0,
                )
                .is_ok()
                {
                    self.post_merge_status = VerificationStatus::Passed;
                    self.post_merge_verified = Some(true);
                }
            }
            6 => {
                if check_post_merge_preconditions(
                    self.phase,
                    self.four_state.merge_status,
                    VerificationStatus::Failed,
                    Some(1),
                    1,
                    1,
                )
                .is_ok()
                {
                    self.post_merge_status = VerificationStatus::Failed;
                    self.post_merge_verified = Some(false);
                }
            }
            7 => {
                if self.reservation == TraceReservation::Active
                    && self.four_state.execution_status != ExecutionStatus::Running
                    && self.budget.apply_settle(1, 1).is_ok()
                {
                    self.reservation = TraceReservation::Settled;
                }
            }
            8 => {
                if self.reservation == TraceReservation::Active
                    && check_mark_unknown_preconditions(
                        self.four_state.delivery_status,
                        Some(self.four_state.delivery_status),
                    )
                    .is_ok()
                    && self.budget.apply_mark_unknown(1).is_ok()
                {
                    if self.four_state.execution_status == ExecutionStatus::Running {
                        self.four_state.execution_status = ExecutionStatus::Failed;
                        self.four_state.verification_status = VerificationStatus::NotRun;
                        self.four_state.merge_status = MergeStatus::NotApplicable;
                        self.four_state.delivery_status = DeliveryStatus::Failed;
                    }
                    self.reservation = TraceReservation::UnknownPending;
                    self.phase = TaskPhase::ReconciliationPending;
                }
            }
            9 => {
                if self.reservation == TraceReservation::UnknownPending
                    && self.budget.apply_reconcile_unknown(1, 1).is_ok()
                {
                    self.reservation = TraceReservation::Settled;
                    if self.phase == TaskPhase::ReconciliationPending {
                        self.phase = if self.four_state.delivery_status == DeliveryStatus::Delivered
                        {
                            TaskPhase::Completed
                        } else if self.four_state.merge_status == MergeStatus::Applied
                            && self.post_merge_verified.is_none()
                        {
                            TaskPhase::Reverifying
                        } else {
                            TaskPhase::Failed
                        };
                    }
                }
            }
            10 => {
                if self.reservation == TraceReservation::Active
                    && self.four_state.execution_status != ExecutionStatus::Running
                {
                    let res = self.budget.apply_settle(1, 3);
                    assert!(matches!(res, Err(BudgetOpError::BudgetOverrun { .. })));
                }
            }
            _ => {
                if check_delivery_preconditions(
                    self.four_state.execution_status,
                    self.four_state.verification_status,
                    self.baseline_clean,
                    self.four_state.merge_status,
                    self.post_merge_status,
                    unknown_pending,
                )
                .is_ok()
                {
                    self.four_state.delivery_status = DeliveryStatus::Delivered;
                    self.phase = TaskPhase::Completed;
                }
            }
        }
        self.assert_invariants();
    }
}

fn delivery_trace(actions: [u8; 8]) -> DeliveryTraceState {
    let mut state = DeliveryTraceState::new_dispatched();
    state.assert_invariants();
    for op in actions {
        state.apply_op(op);
    }
    state
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(kani, kani::unwind(10))]
#[cfg_attr(not(kani), test)]
fn proof_delivery_requires_verified_merged_and_zero_unknown() {
    delivery_invariants_check(
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    );
    delivery_trace(kani::any());
}

fn classify_seq(
    initialized: bool,
    same_run: bool,
    last_seq: u64,
    env_seq: u64,
    digest_matches: bool,
) {
    let res =
        classify_envelope_sequence_pure(initialized, same_run, last_seq, env_seq, digest_matches);
    if initialized && !same_run {
        assert!(matches!(res, Err(EnvelopeSequenceRejection::RunIdMismatch)));
    } else if env_seq == 0 {
        if last_seq == u64::MAX {
            assert!(matches!(
                res,
                Err(EnvelopeSequenceRejection::ArithmeticOverflow)
            ));
        } else {
            assert!(matches!(
                res,
                Err(EnvelopeSequenceRejection::OutOfOrder {
                    expected,
                    actual: 0,
                }) if expected == last_seq + 1
            ));
        }
    } else if env_seq <= last_seq {
        if digest_matches {
            assert!(expect_ok(res) == EnvelopeSequenceDecision::DuplicateIgnored);
        } else {
            assert!(matches!(
                res,
                Err(EnvelopeSequenceRejection::SequenceConflict { seq }) if seq == env_seq
            ));
        }
    } else {
        let expected = last_seq + 1;
        if env_seq == expected {
            assert!(
                expect_ok(res)
                    == EnvelopeSequenceDecision::ApplyNext {
                        expected_seq: expected
                    }
            );
        } else {
            assert!(matches!(
                res,
                Err(EnvelopeSequenceRejection::OutOfOrder {
                    expected: exp,
                    actual,
                }) if exp == expected && actual == env_seq
            ));
        }
    }
}

fn replay_two_events_once(initial: u64, amount: u64) -> (u64, BudgetBalances) {
    let mut initialized = false;
    let mut last_seq = 0u64;

    assert!(
        expect_ok(classify_envelope_sequence_pure(
            initialized,
            false,
            last_seq,
            1,
            false
        )) == EnvelopeSequenceDecision::ApplyNext { expected_seq: 1 }
    );
    let mut acct = BudgetBalances::new(initial);
    initialized = true;
    last_seq = 1;

    if amount > 0 && amount <= initial {
        assert!(
            expect_ok(classify_envelope_sequence_pure(
                initialized,
                true,
                last_seq,
                2,
                false
            )) == EnvelopeSequenceDecision::ApplyNext { expected_seq: 2 }
        );
        expect_ok(acct.apply_reserve(amount));
        last_seq = 2;
    }

    check_balances(&acct, initial);
    (last_seq, acct)
}

fn replay_two_events(initial: u64, amount: u64) {
    let (seq_a, acct_a) = replay_two_events_once(initial, amount);
    let (seq_b, acct_b) = replay_two_events_once(initial, amount);
    assert!(seq_a == seq_b);
    assert!(acct_a == acct_b);

    let snap = acct_a;
    assert!(
        expect_ok(classify_envelope_sequence_pure(true, true, seq_a, 1, true))
            == EnvelopeSequenceDecision::DuplicateIgnored
    );
    assert!(matches!(
        classify_envelope_sequence_pure(true, true, seq_a, 1, false),
        Err(EnvelopeSequenceRejection::SequenceConflict { seq: 1 })
    ));
    if seq_a == 2 {
        assert!(
            expect_ok(classify_envelope_sequence_pure(true, true, seq_a, 2, true))
                == EnvelopeSequenceDecision::DuplicateIgnored
        );
        assert!(matches!(
            classify_envelope_sequence_pure(true, true, seq_a, 2, false),
            Err(EnvelopeSequenceRejection::SequenceConflict { seq: 2 })
        ));
    }
    assert!(acct_a == snap);
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), test)]
fn proof_replay_idempotency_determinism() {
    classify_seq(
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    );
    replay_two_events(kani::any(), kani::any());
}

#[cfg(not(kani))]
fn full_kernel_replay_witness(initial: u64, timestamp: u64) {
    let first = KernelState::new_empty()
        .transition(
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "u".into(),
                    initial,
                    is_real_currency: false,
                }],
            },
            "r",
            "e",
            None,
            timestamp,
        )
        .unwrap();
    let second = first
        .state
        .transition(
            Command::CreateTask {
                task_id: "a".into(),
                title: "a".into(),
            },
            "r",
            "e",
            None,
            timestamp,
        )
        .unwrap();
    let mut events = first.events;
    events.extend(second.events);

    let mut a = replay_events(None, &events).unwrap();
    let b = replay_events(None, &events).unwrap();
    assert_eq!(a, b);
    assert_eq!(a.state_hash().unwrap(), b.state_hash().unwrap());
    for e in &events {
        assert_eq!(a.apply_envelope(e).unwrap(), ApplyOutcome::DuplicateIgnored);
    }
    assert_eq!(a, second.state);

    // Conflicting digest at an already-applied sequence number must fail.
    let conflict = EventEnvelope {
        seq: 2,
        run_id: "r".into(),
        event_id: "e-conflict".into(),
        idempotency_key: None,
        timestamp_ms: timestamp,
        payload: EventPayload::TaskCreated {
            task_id: "b".into(),
            title: "b".into(),
        },
    };
    assert!(matches!(
        a.apply_envelope(&conflict),
        Err(CoreError::SequenceConflict { seq: 2, .. })
    ));

    // Sequence 0 must be rejected without mutating state.
    let zero_seq = EventEnvelope {
        seq: 0,
        run_id: "r".into(),
        event_id: "e-zero".into(),
        idempotency_key: None,
        timestamp_ms: timestamp,
        payload: EventPayload::TaskCreated {
            task_id: "c".into(),
            title: "c".into(),
        },
    };
    assert!(matches!(
        a.apply_envelope(&zero_seq),
        Err(CoreError::OutOfOrderSequence {
            expected: 3,
            actual: 0,
            ..
        })
    ));
    assert_eq!(a, second.state);
}

#[cfg(not(kani))]
#[test]
fn concrete_witnesses_for_symbolic_inputs() {
    let max = i64::MAX as u64;
    let boundaries = [0, 1, 2, max - 1, max, max + 1, u64::MAX];
    for n in boundaries {
        full_kernel_replay_witness(n, u64::MAX);
        for amount in [0, 1, max, n, u64::MAX] {
            replay_two_events(n, amount);
            for actual in [0, 1, n, n.saturating_add(1), u64::MAX] {
                decision(amount, n, actual);
                protected(n, amount, 1, actual);
                protected(n, 1, amount, actual);
                for branch in 0..3 {
                    ledger(n, amount, actual, branch);
                }
            }
        }
    }

    // Exhaustive sequence classification witnesses including u64::MAX + seq 0.
    for initialized in [false, true] {
        for same_run in [false, true] {
            for last_seq in [0, 1, 2, u64::MAX - 1, u64::MAX] {
                for env_seq in [0, 1, 2, 3, u64::MAX - 1, u64::MAX] {
                    for digest_matches in [false, true] {
                        classify_seq(initialized, same_run, last_seq, env_seq, digest_matches);
                    }
                }
            }
        }
    }

    // Exhaustive FourState + check_delivery_preconditions matrix.
    for exec_v in 0..6 {
        for verif_v in 0..3 {
            for merge_v in 0..7 {
                for delivery_v in 0..5 {
                    for baseline_v in 0..3 {
                        for post_merge_v in 0..3 {
                            for unk in [0, 1, u64::MAX] {
                                delivery_invariants_check(
                                    exec_v,
                                    verif_v,
                                    merge_v,
                                    delivery_v,
                                    baseline_v,
                                    post_merge_v,
                                    unk,
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    for bytes in [
        b"" as &[u8],
        b"../a",
        b"A:x",
        b"./C:/",
        b"\\root",
        b"\xff",
        b"ab..cd",
        b"a/../b",
        b"a\\b",
    ] {
        path(bytes);
    }

    for (ops, expect_delivered) in [
        ([0, 1, 2, 3, 5, 7, 11, 11], true),
        ([0, 1, 2, 8, 3, 5, 11, 9], false),
        ([0, 1, 2, 3, 5, 8, 11, 9], false),
        ([0, 1, 2, 3, 5, 11, 8, 11], true),
        ([0, 1, 2, 3, 6, 4, 10, 11], false),
        ([0, 1, 2, 3, 5, 11, 3, 6], true),
    ] {
        let s = delivery_trace(ops);
        assert_eq!(
            s.four_state.delivery_status == DeliveryStatus::Delivered,
            expect_delivered
        );
        if expect_delivered {
            assert_eq!(s.budget.unknown_pending_count, 0);
        }
    }

    // Concrete wrapper parity checks (UTF-8 / Windows path normalization, BudgetAccount,
    // classify_envelope_sequence, and FourState::check_invariants).
    assert_eq!(
        normalize_owned_path(".\\src\\模块\\lib.rs").unwrap(),
        "src/模块/lib.rs"
    );
    assert!(normalize_owned_path("..\\escape.rs").is_err());
    assert!(normalize_owned_path("a\\..\\b.rs").is_err());
    assert!(normalize_owned_path("C:\\Windows\\win.ini").is_err());
    assert!(normalize_owned_path("a\u{0085}b").is_err());

    let mut acct = BudgetAccount::new(BudgetUnitSpec {
        unit: "u".into(),
        is_real_currency: false,
        initial: 10,
    })
    .unwrap();
    let mut bal = BudgetBalances::new(10);
    assert_eq!(acct.balances(), bal);
    assert_eq!(acct.apply_reserve(4).is_ok(), bal.apply_reserve(4).is_ok());
    assert_eq!(acct.balances(), bal);
    assert_eq!(
        acct.apply_mark_unknown(4).is_ok(),
        bal.apply_mark_unknown(4).is_ok()
    );
    assert_eq!(acct.balances(), bal);
    assert!(matches!(
        acct.apply_reconcile_unknown(4, 11),
        Err(CoreError::BudgetOverrun {
            reserved: 4,
            actual: 11,
            available: 6,
            ..
        })
    ));
    assert_eq!(
        bal.apply_reconcile_unknown(4, 11),
        Err(BudgetOpError::BudgetOverrun {
            reserved: 4,
            actual: 11,
            available: 6,
        })
    );
    assert_eq!(acct.balances(), bal);
    assert_eq!(
        acct.apply_reconcile_unknown(4, 7).is_ok(),
        bal.apply_reconcile_unknown(4, 7).is_ok()
    );
    assert_eq!(acct.balances(), bal);

    assert_eq!(
        classify_envelope_sequence(true, "r", 1, "x", 2, false).is_err(),
        classify_envelope_sequence_pure(true, false, 1, 2, false).is_err()
    );
    assert_eq!(
        classify_envelope_sequence(true, "r", 1, "r", 2, false).unwrap(),
        classify_envelope_sequence_pure(true, true, 1, 2, false).unwrap()
    );
    assert_eq!(
        classify_envelope_sequence(true, "r", 1, "r", 1, true).unwrap(),
        classify_envelope_sequence_pure(true, true, 1, 1, true).unwrap()
    );

    let bad_four = FourState {
        execution_status: ExecutionStatus::Running,
        verification_status: VerificationStatus::Passed,
        merge_status: MergeStatus::Pending,
        delivery_status: DeliveryStatus::Pending,
    };
    assert_eq!(
        bad_four.check_invariants(None, None).unwrap_err(),
        bad_four.check_invariants_static(None, None).unwrap_err()
    );
}
