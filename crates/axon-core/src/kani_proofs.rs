//! Kani and cargo test compile the same functions. Only the source of inputs differs.
#[cfg(kani)]
use crate as api;
#[cfg(not(kani))]
use axon_core as api;

use api::{
    ApplyOutcome, BudgetUnitSpec, Command, CoreError, DeliveryStatus, ExecutionStatus, KernelState,
    MergeStatus, VerificationStatus,
    budget::{SettlementHold, decide_settlement},
    path::normalize_owned_path,
    replay_events,
};

// The integration test also supplies nonzero, boundary and failing cases below.
#[cfg(not(kani))]
mod kani {
    pub fn any<T: Default>() -> T {
        T::default()
    }
}

fn initialize(initial: u64) -> Command {
    Command::InitializeRun {
        budgets: vec![BudgetUnitSpec {
            unit: "u".into(),
            initial,
            is_real_currency: false,
        }],
    }
}

fn create(id: &str) -> Command {
    Command::CreateTask {
        task_id: id.into(),
        title: id.into(),
    }
}
fn reserve(id: &str, amount: u64) -> Command {
    Command::ReserveBudget {
        task_id: id.into(),
        reservation_id: id.into(),
        unit: "u".into(),
        amount,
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
        reason: "?".into(),
    }
}
fn reconcile(actual_amount: u64) -> Command {
    Command::ReconcileBudgetUnknown {
        reservation_id: "a".into(),
        actual_amount,
        note: None,
    }
}

fn check(s: &KernelState, initial: u64) {
    let b = &s.budgets["u"];
    assert_eq!(b.initial, initial);
    // A wide oracle cannot wrap even if all three balances are u64::MAX.
    assert_eq!(
        u128::from(b.available) + u128::from(b.reserved) + u128::from(b.settled),
        u128::from(initial)
    );
    assert!(b.unknown_held <= b.reserved);
    if initial <= i64::MAX as u64 {
        assert!(i64::try_from(b.available).is_ok());
        assert!(i64::try_from(b.settled).is_ok());
        assert!(i64::try_from(b.reserved).is_ok());
    }
    s.verify_invariants().unwrap();
    for task in s.tasks.values() {
        let f = &task.four_state;
        if f.delivery_status == DeliveryStatus::Delivered {
            assert_eq!(f.execution_status, ExecutionStatus::Succeeded);
            assert_eq!(f.verification_status, VerificationStatus::Passed);
            assert_eq!(f.merge_status, MergeStatus::Applied);
            assert_eq!(task.baseline_clean, Some(true));
            assert_eq!(task.post_merge_verified, Some(true));
            assert_eq!(task.unknown_pending_reservations, 0);
            if s.tasks.len() == 1 {
                assert_eq!(b.unknown_pending_count, 0);
            }
        }
    }
}

fn step(s: &KernelState, c: Command) -> Result<KernelState, CoreError> {
    let next = s.transition(c, "r", "e", None, s.last_seq + 1)?.state;
    check(
        &next,
        if s.initialized {
            s.budgets["u"].initial
        } else {
            next.budgets["u"].initial
        },
    );
    Ok(next)
}

fn start(initial: u64) -> KernelState {
    let s = step(&KernelState::new_empty(), initialize(initial)).unwrap();
    check(&s, initial);
    step(&s, create("a")).unwrap()
}

fn decision(reserved: u64, available: u64, actual: u64) {
    let wide = u128::from(reserved) + u128::from(available);
    let result = decide_settlement(reserved, available, Ok(actual));
    if u128::from(actual) > wide {
        assert_eq!(
            result,
            Err(SettlementHold::Overrun {
                actual,
                capacity: wide as u64
            })
        );
    } else {
        assert_eq!(result, Ok(actual));
        assert!(u128::from(actual.saturating_sub(reserved)) <= u128::from(available));
    }
    assert_eq!(
        decide_settlement(reserved, available, Err("?")),
        Err(SettlementHold::Unknown("?"))
    );
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), test)]
fn proof_decide_settlement_conservation_and_bounds() {
    decision(kani::any::<u64>(), kani::any::<u64>(), kani::any::<u64>());
}

fn ledger(initial: u64, amount: u64, actual: u64, branch: u8) {
    let init = start(initial);
    let result = step(&init, reserve("a", amount));
    if amount == 0 || amount > initial {
        assert!(result.is_err());
        check(&init, initial);
        return;
    }
    let reserved = result.unwrap();
    assert_eq!(reserved.budgets["u"].reserved, amount);
    let result = match branch % 3 {
        0 => step(&reserved, settle("a", actual)),
        1 => {
            let s = step(
                &reserved,
                Command::ReleaseBudget {
                    reservation_id: "a".into(),
                    reason: String::new(),
                },
            )
            .unwrap();
            assert_eq!(s.budgets["u"].available, initial);
            return;
        }
        _ => {
            let held = step(&reserved, unknown()).unwrap();
            assert_eq!(held.budgets["u"].unknown_held, amount);
            step(&held, reconcile(actual))
        }
    };
    if actual > initial {
        assert!(matches!(result, Err(CoreError::BudgetOverrun { .. })));
    } else {
        let s = result.unwrap();
        let b = &s.budgets["u"];
        assert_eq!(
            (b.available, b.settled, b.reserved, b.unknown_pending_count),
            (initial - actual, actual, 0, 0)
        );
    }
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(kani, kani::unwind(257))]
#[cfg_attr(not(kani), test)]
fn proof_budget_ledger_conservation_across_transitions() {
    ledger(kani::any(), kani::any(), kani::any(), kani::any());
}

fn protected(initial: u64, hold: u64, ordinary: u64, actual: u64) {
    if hold == 0 || hold > initial {
        return;
    }
    let s = step(&start(initial), reserve("a", hold)).unwrap();
    let s = step(&s, unknown()).unwrap();
    let s = step(&s, create("b")).unwrap();
    let spendable = initial - hold;
    let r = step(&s, reserve("b", ordinary));
    assert_eq!(r.is_ok(), ordinary != 0 && ordinary <= spendable);
    let Ok(reserved) = r else { return };
    let b = &reserved.budgets["u"];
    assert_eq!(b.unknown_held, hold);
    assert_eq!(b.available, spendable - ordinary);
    let settled = step(&reserved, settle("b", actual));
    assert_eq!(settled.is_ok(), actual <= spendable);
    let after = settled.as_ref().unwrap_or(&reserved);
    let b = &after.budgets["u"];
    assert_eq!((b.unknown_held, b.unknown_pending_count), (hold, 1));
    assert!(b.settled <= spendable);
    if actual <= spendable {
        assert_eq!(
            (b.reserved, b.available, b.settled),
            (hold, spendable - actual, actual)
        );
    } else {
        assert!(matches!(settled, Err(CoreError::BudgetOverrun { .. })));
    }
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(kani, kani::unwind(257))]
#[cfg_attr(not(kani), test)]
fn proof_unknown_hold_cannot_be_spent_by_subsequent_reserve_or_settle() {
    protected(kani::any(), kani::any(), kani::any(), kani::any());
}

// A fixed dispatched prefix, then adversarial commands (including duplicates
// and out-of-order commands). A rejected command leaves the state unchanged.
fn delivery(actions: [u8; 8]) -> KernelState {
    let reserved = step(&start(2), reserve("a", 1)).unwrap();
    let mut s = step(
        &reserved,
        Command::DispatchAttempt {
            task_id: "a".into(),
            attempt_id: "a".into(),
            reservation_id: "a".into(),
            baseline_commit: "b".into(),
        },
    )
    .unwrap();
    for op in actions {
        let task_id = "a".into();
        let attempt_id = "a".into();
        let cmd = match op % 12 {
            0 => Command::FinishExecution {
                task_id,
                attempt_id,
                status: ExecutionStatus::Succeeded,
                summary: String::new(),
            },
            1 => Command::RecordVerification {
                task_id,
                attempt_id,
                status: VerificationStatus::Passed,
                exit_code: Some(0),
                tests_run: 1,
                tests_failed: 0,
                summary: String::new(),
            },
            2 => Command::RecordBaselineCheck {
                task_id,
                attempt_id,
                observed_commit: "b".into(),
                clean: true,
                reason: None,
            },
            3 | 4 => Command::RecordMerge {
                task_id,
                attempt_id,
                status: if op % 12 == 3 {
                    MergeStatus::Applied
                } else {
                    MergeStatus::RolledBack
                },
                merged_commit: Some("m".into()),
                patch_path: None,
                diagnostic: None,
            },
            5 | 6 => {
                let failed = op % 12 == 6;
                Command::RecordPostMergeVerification {
                    task_id,
                    attempt_id,
                    status: if failed {
                        VerificationStatus::Failed
                    } else {
                        VerificationStatus::Passed
                    },
                    exit_code: Some(i32::from(failed)),
                    tests_run: 1,
                    tests_failed: u32::from(failed),
                    summary: String::new(),
                }
            }
            7 => settle("a", 1),
            8 => unknown(),
            9 => reconcile(1),
            10 => settle("a", 3),
            _ => Command::RecordDelivery {
                task_id,
                attempt_id,
            },
        };
        // Caller protocol: only publish a paid attempt. Do not assume
        // anything about the resulting flags or pending counts. The raw
        // command counterexamples live in spec_conformance.
        if matches!(cmd, Command::RecordDelivery { .. })
            && !matches!(
                s.reservations["a"].status,
                api::ReservationStatus::Settled { .. }
            )
        {
            continue;
        }
        if let Ok(next) = step(&s, cmd) {
            s = next;
        }
    }
    s
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(kani, kani::unwind(257))]
#[cfg_attr(not(kani), test)]
fn proof_delivery_requires_verified_merged_and_zero_unknown() {
    delivery(kani::any());
}

fn path(bytes: &[u8]) {
    // The production entry point accepts &str. Reject non-UTF-8 before calling it.
    if let Ok(raw) = std::str::from_utf8(bytes)
        && let Ok(normalized) = normalize_owned_path(raw)
    {
        assert!(!normalized.is_empty());
        assert!(!normalized.starts_with('/'));
        assert!(!normalized.contains('\\'));
        assert!(
            !normalized
                .split('/')
                .any(|p| p == ".." || p == "." || p.is_empty())
        );
        let b = normalized.as_bytes();
        assert!(!(b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':'));
    }
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(kani, kani::unwind(65))]
#[cfg_attr(not(kani), test)]
fn proof_validate_relative_path_never_panics_and_rejects_traversal() {
    let bytes = kani::any::<[u8; 6]>();
    let len = usize::from(kani::any::<u8>() % 7);
    path(&bytes[..len]);
}

fn replay(initial: u64, timestamp: u64) {
    let first = KernelState::new_empty()
        .transition(initialize(initial), "r", "e", None, timestamp)
        .unwrap();
    let second = first
        .state
        .transition(create("a"), "r", "e", None, timestamp)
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
}

#[cfg_attr(kani, kani::proof)]
#[cfg_attr(kani, kani::unwind(1025))]
#[cfg_attr(not(kani), test)]
fn proof_replay_idempotency_determinism() {
    replay(kani::any(), kani::any());
}

#[cfg(not(kani))]
#[test]
fn concrete_witnesses_for_symbolic_inputs() {
    let max = i64::MAX as u64;
    for n in [0, 1, 2, max - 1, max, max + 1, u64::MAX] {
        replay(n, u64::MAX);
        for amount in [0, 1, max, n, u64::MAX] {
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
    for ops in [
        [0, 1, 2, 3, 5, 7, 11, 11],
        [0, 1, 2, 3, 5, 8, 11, 9],
        [0, 1, 2, 3, 5, 11, 8, 11],
        [0, 1, 2, 3, 6, 4, 10, 11],
    ] {
        let s = delivery(ops);
        assert_eq!(
            s.tasks["a"].four_state.delivery_status == DeliveryStatus::Delivered,
            ops[5] == 7
        );
    }
}
