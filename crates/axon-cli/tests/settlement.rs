//! Table-driven budget settlement tests for `axon_cli::pipeline::finalize_attempt_budget`.

use std::path::Path;

use axon_cli::pipeline::{ResolvedCost, finalize_attempt_budget};
use axon_core::{BudgetUnitSpec, Command as CoreCmd, ExecutionStatus, KernelState};
use axon_store::SqliteStore;
use tempfile::TempDir;

const UNIT: &str = "offline_units";
const INITIAL: u64 = 100;
const RESERVED: u64 = 30;
const RES_ID: &str = "res-1";

fn setup_attempt(db: &Path, run_id: &str) -> (SqliteStore, KernelState, u64) {
    let mut store = SqliteStore::open(db).unwrap();
    store
        .execute_command(
            run_id,
            Some("init"),
            100,
            CoreCmd::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: UNIT.into(),
                    is_real_currency: false,
                    initial: INITIAL,
                }],
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("create"),
            110,
            CoreCmd::CreateTask {
                task_id: "t1".into(),
                title: "settlement test task".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("res"),
            120,
            CoreCmd::ReserveBudget {
                reservation_id: RES_ID.into(),
                task_id: "t1".into(),
                unit: UNIT.into(),
                amount: RESERVED,
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("disp"),
            130,
            CoreCmd::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                reservation_id: RES_ID.into(),
                baseline_commit: "deadbeef".into(),
            },
        )
        .unwrap();
    let out = store
        .execute_command(
            run_id,
            Some("finish"),
            140,
            CoreCmd::FinishExecution {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                status: ExecutionStatus::Succeeded,
                summary: "attempt finished".into(),
            },
        )
        .unwrap();
    (store, out.state, 200)
}

#[test]
fn finalize_attempt_budget_table() {
    let confirmed = |amount| ResolvedCost::Confirmed {
        amount,
        source: "provider_usage",
    };
    let unknown = |reason: &str| ResolvedCost::Unknown {
        reason: reason.to_owned(),
    };
    // name, cost, stale balance, repetitions, expected settlement
    let cases = [
        (
            "known_cost_within_reserve",
            confirmed(20),
            None,
            1,
            Some(20),
        ),
        ("exact_cap", confirmed(INITIAL), None, 1, Some(INITIAL)),
        ("overrun", confirmed(INITIAL + 1), None, 1, None),
        (
            "unknown_cost",
            unknown("provider omitted usage"),
            None,
            1,
            None,
        ),
        ("idempotent_repeat_settle", confirmed(20), None, 2, Some(20)),
        (
            "idempotent_repeat_unknown",
            unknown("stream truncated"),
            None,
            2,
            None,
        ),
        (
            "kernel_rejected_budget_overrun",
            confirmed(INITIAL + 20),
            Some(500),
            1,
            None,
        ),
    ];
    for (name, cost, stale_available, calls, expected) in cases {
        let tmp = TempDir::new().unwrap();
        let db = tmp.path().join(format!("{name}.db"));
        let run_id = format!("run_{name}");
        let (mut store, mut state, mut ts) = setup_attempt(&db, &run_id);
        let initial_merge = state.tasks["t1"].four_state.merge_status;
        let mut next_ts = || {
            ts += 10;
            ts
        };
        if let Some(inflated) = stale_available {
            state.budgets.get_mut(UNIT).unwrap().available = inflated;
        }
        let expected_hold = expected.is_none().then_some(RESERVED);
        let mut last_sequence = None;
        for call_idx in 0..calls {
            let mut errors = Vec::new();
            let (settled, held_unknown, err_msg) = finalize_attempt_budget(
                &mut store,
                &run_id,
                RES_ID,
                UNIT,
                RESERVED,
                &cost,
                "table test",
                &mut next_ts,
                &mut errors,
                &mut state,
                Some("settle"),
                Some("unknown"),
            )
            .unwrap_or_else(|e| panic!("case {name} call {call_idx} failed: {e}"));
            assert_eq!((settled, held_unknown), (expected, expected_hold), "{name}");
            assert_eq!(err_msg.is_some(), expected.is_none(), "{name}");
            assert_eq!(
                errors,
                err_msg.iter().cloned().collect::<Vec<_>>(),
                "{name}"
            );
            if stale_available.is_some() {
                assert!(err_msg.unwrap().contains("available 70"), "{name}");
            }
            assert_eq!(
                state.tasks["t1"].four_state.merge_status, initial_merge,
                "{name}"
            );
            let acct = &state.budgets[UNIT];
            let expected_balance = match expected {
                Some(n) => (INITIAL - n, 0, n, 0, 0),
                None => (INITIAL - RESERVED, RESERVED, 0, RESERVED, 1),
            };
            assert_eq!(
                (
                    acct.available,
                    acct.reserved,
                    acct.settled,
                    acct.unknown_held,
                    acct.unknown_pending_count
                ),
                expected_balance,
                "{name}"
            );
            store.checkpoint_wal().unwrap();
            let replay = SqliteStore::open_read_only(&db)
                .unwrap()
                .replay_verify(&run_id)
                .unwrap();
            assert!(
                replay.ok
                    && replay.conservation_ok
                    && replay.states_match
                    && replay.db_tables_match,
                "{name}"
            );
            assert_eq!(replay.budgets.len(), 1, "{name}");
            let row = &replay.budgets[0];
            assert_eq!(
                (
                    row.available,
                    row.reserved,
                    row.settled,
                    row.unknown_held,
                    row.unknown_pending_count
                ),
                expected_balance,
                "{name}"
            );
            if let Some(seq) = last_sequence {
                assert_eq!(replay.final_seq, seq, "duplicate event for {name}");
            }
            last_sequence = Some(replay.final_seq);
        }
    }
}
