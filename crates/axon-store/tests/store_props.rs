//! Seeded SQLite WAL store property tests verifying atomic persistence, idempotent
//! replay, checkpoint restart recovery, and zero DB-byte mutation during read-only replay.

use axon_core::{BudgetUnitSpec, Command, ExecutionStatus, MergeStatus, VerificationStatus};
use axon_store::{SqliteStore, StoreError};
use tempfile::TempDir;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() as usize) % n
        }
    }
}

#[test]
fn v013_store_seeded_restart_idempotency_and_readonly_replay() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("store-props.db");
    let run_id = "run_store_props";
    let seed = std::env::var("AXON_PROP_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0xA804_5702_0130);
    let mut rng = Rng(seed);

    let mut store = SqliteStore::open(&db).unwrap();
    store
        .execute_command(
            run_id,
            Some("k-init"),
            1,
            Command::InitializeRun {
                budgets: vec![
                    BudgetUnitSpec {
                        unit: "logical".into(),
                        is_real_currency: false,
                        initial: 100,
                    },
                    BudgetUnitSpec {
                        unit: "tokens".into(),
                        is_real_currency: false,
                        initial: 200,
                    },
                ],
            },
        )
        .unwrap();
    for t in ["t1", "t2"] {
        store
            .execute_command(
                run_id,
                Some(&format!("k-create-{t}")),
                2,
                Command::CreateTask {
                    task_id: t.into(),
                    title: t.into(),
                },
            )
            .unwrap();
    }

    let mut res_id = 0u64;
    let mut att_id = 0u64;
    let mut last_keyed: Option<(String, Command)> = None;
    let mut known_res: Vec<String> = Vec::new();
    let mut known_atts: Vec<(String, String)> = Vec::new();

    for step in 0..80u64 {
        let tid = if rng.range(2) == 0 { "t1" } else { "t2" };
        let unit = if rng.range(2) == 0 {
            "logical"
        } else {
            "tokens"
        };
        let key = format!("k-step-{step}");
        let cmd = match rng.range(9) {
            0 => {
                res_id += 1;
                let rid = format!("r{res_id}");
                known_res.push(rid.clone());
                Command::ReserveBudget {
                    reservation_id: rid,
                    task_id: tid.into(),
                    unit: unit.into(),
                    amount: (rng.range(30) + 1) as u64,
                }
            }
            1 => {
                let Some(rid) = known_res.get(rng.range(known_res.len().max(1))).cloned() else {
                    continue;
                };
                att_id += 1;
                let aid = format!("a{att_id}");
                known_atts.push((tid.into(), aid.clone()));
                Command::DispatchAttempt {
                    task_id: tid.into(),
                    attempt_id: aid,
                    reservation_id: rid,
                    baseline_commit: "b0".into(),
                }
            }
            2 => {
                let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned()
                else {
                    continue;
                };
                Command::FinishExecution {
                    task_id: t,
                    attempt_id: a,
                    status: if rng.range(2) == 0 {
                        ExecutionStatus::Succeeded
                    } else {
                        ExecutionStatus::Failed
                    },
                    summary: "s".into(),
                }
            }
            3 => {
                let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned()
                else {
                    continue;
                };
                Command::RecordVerification {
                    task_id: t,
                    attempt_id: a,
                    status: VerificationStatus::Passed,
                    exit_code: Some(0),
                    tests_run: 1,
                    tests_failed: 0,
                    summary: "v".into(),
                }
            }
            4 => {
                let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned()
                else {
                    continue;
                };
                Command::RecordBaselineCheck {
                    task_id: t,
                    attempt_id: a,
                    observed_commit: "b0".into(),
                    clean: true,
                    reason: None,
                }
            }
            5 => {
                let Some((t, a)) = known_atts.get(rng.range(known_atts.len().max(1))).cloned()
                else {
                    continue;
                };
                Command::RecordMerge {
                    task_id: t,
                    attempt_id: a,
                    status: MergeStatus::Applied,
                    merged_commit: Some("m1".into()),
                    patch_path: None,
                    diagnostic: None,
                }
            }
            6 => {
                let Some(rid) = known_res.get(rng.range(known_res.len().max(1))).cloned() else {
                    continue;
                };
                Command::SettleBudget {
                    reservation_id: rid,
                    actual_amount: rng.range(40) as u64,
                    note: None,
                }
            }
            7 => {
                let Some(rid) = known_res.get(rng.range(known_res.len().max(1))).cloned() else {
                    continue;
                };
                Command::ReconcileBudgetUnknown {
                    reservation_id: rid,
                    actual_amount: rng.range(40) as u64,
                    note: None,
                }
            }
            _ => Command::CancelTask {
                task_id: tid.into(),
                reason: "c".into(),
            },
        };

        if let Ok(out) = store.execute_command(run_id, Some(&key), 10 + step, cmd.clone()) {
            assert!(!out.replayed_idempotently);
            last_keyed = Some((key.clone(), cmd.clone()));

            // Immediate duplicate retry with same key must replay idempotently.
            let dup = store
                .execute_command(run_id, Some(&key), 200 + step, cmd)
                .unwrap();
            assert!(dup.replayed_idempotently);
            assert!(dup.events.is_empty());

            // Same key with mismatched payload MUST fail with IdempotencyConflict.
            let bad = store.execute_command(
                run_id,
                Some(&key),
                201 + step,
                Command::CreateTask {
                    task_id: "conflict-probe".into(),
                    title: "bad".into(),
                },
            );
            assert!(matches!(bad, Err(StoreError::IdempotencyConflict { .. })));
        }

        // Periodically checkpoint, reopen store, and verify read-only replay byte immutability.
        if step % 20 == 19 {
            store.save_checkpoint(run_id, 500 + step).unwrap();
            store.checkpoint_wal().unwrap();
            drop(store);
            let before = std::fs::read(&db).unwrap();
            let ro = SqliteStore::open_read_only(&db).unwrap();
            let v = ro.replay_verify(run_id).unwrap();
            drop(ro);
            assert!(v.ok, "replay failed at step {step} seed={seed}: {v:?}");
            assert_eq!(before, std::fs::read(&db).unwrap());
            store = SqliteStore::open(&db).unwrap();
        }
    }

    store.checkpoint_wal().unwrap();
    drop(store);

    // Final duplicate check after restart.
    if let Some((k, cmd)) = last_keyed {
        let mut reopened = SqliteStore::open(&db).unwrap();
        let dup = reopened
            .execute_command(run_id, Some(&k), 9999, cmd)
            .unwrap();
        assert!(dup.replayed_idempotently);
        reopened.integrity_check().unwrap();
    }

    let ro = SqliteStore::open_read_only(&db).unwrap();
    let final_v = ro.replay_verify(run_id).unwrap();
    assert!(final_v.ok, "final replay failed seed={seed}: {final_v:?}");
    assert!(final_v.conservation_ok);
    assert!(final_v.db_tables_match);
}
