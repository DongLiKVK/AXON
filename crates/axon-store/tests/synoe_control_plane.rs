//! Integration tests for Synoe control-plane persistence, idempotency, cursor catch-up,
//! U04 memory-first `StopGate`, crash-recovery verification, slow-subscriber isolation,
//! L07 overhead telemetry, and cross-repo v1 contract fixtures.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use axon_core::{
    CommandAuthorization, DeliveryStatus, ExecutionPath, IntentStatus, LEGACY_STAGE_MAX_BYTES,
    ManagedCommandKind, ManagedTaskStateMachine, SYNOE_CONTRACT_VERSION, SynoeProtocolError,
    SynoeTerminalState, VerificationObservation,
};
use axon_store::{
    CatchUpOutcome, CommandApplyStatus, ComponentDecision, OverheadRecord, StageDurationsMs,
    StopGate, StopStage, SubscriberCursor, SynoeControlStore, SynoeStoreError,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::tempdir;

const NOW_MS: u64 = 1_767_000_000_000;
const HEX_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const HEX_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const HEX_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const HEX_ZERO: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn env_bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("serialize envelope")
}

fn submit_env(command_id: &str, task_id: &str, generation: u64, payload: Value) -> Value {
    json!({
        "protocol_version": 1,
        "project_id": "proj-synoe",
        "session_id": "sess-001",
        "goal_id": "goal-1",
        "task_id": task_id,
        "attempt_id": "att-1",
        "command_id": command_id,
        "generation": generation,
        "kind": "submit_task",
        "run_id": "run-1",
        "contract_version": SYNOE_CONTRACT_VERSION,
        "payload": payload,
    })
}

fn milestone_env(cmd: &str, task: &str, generation: u64, stage: &str, digest: &str) -> Value {
    json!({
        "protocol_version": 1,
        "project_id": "proj-synoe",
        "session_id": "sess-001",
        "goal_id": "goal-1",
        "task_id": task,
        "attempt_id": "att-1",
        "command_id": cmd,
        "generation": generation,
        "kind": "record_acceptance",
        "run_id": "run-1",
        "contract_version": SYNOE_CONTRACT_VERSION,
        "candidate_digest": digest,
        "payload": { "milestone": stage, "verifier_id": "verifier-1" },
    })
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("contracts")
        .join("synoe_v1")
        .join(name)
}

#[test]
fn wal_synchronous_full_and_independent_tables() {
    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("synoe.sqlite");
    let store = SynoeControlStore::open(&db).expect("open store");

    assert_eq!(
        store
            .query_journal_mode()
            .expect("journal")
            .to_ascii_lowercase(),
        "wal"
    );
    assert_eq!(store.query_synchronous().expect("sync"), 2); // FULL
    assert_eq!(store.query_foreign_keys().expect("fk"), 1);

    let conn = Connection::open(&db).expect("inspect db");
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name ASC")
        .expect("prepare");
    let tables: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .expect("query")
        .collect::<Result<Vec<_>, _>>()
        .expect("collect");
    for expected in [
        "synoe_commands",
        "synoe_cursors",
        "synoe_epochs",
        "synoe_events",
        "synoe_op_intents",
        "synoe_overhead_records",
        "synoe_tasks",
    ] {
        assert!(
            tables.iter().any(|t| t == expected),
            "missing table {expected}"
        );
    }
    assert!(
        !tables.iter().any(|t| t == "runs"),
        "must not create legacy schema.rs tables"
    );
}

#[test]
fn idempotent_command_replay_and_conflict_rejection() {
    let store = SynoeControlStore::open_in_memory().expect("open");
    let raw = env_bytes(&submit_env(
        "cmd-idem",
        "task-1",
        1,
        json!({ "title": "alpha" }),
    ));
    let first = store
        .apply_envelope(&raw, NOW_MS, LEGACY_STAGE_MAX_BYTES)
        .expect("first apply");
    assert_eq!(first.status, CommandApplyStatus::Applied);

    let replay = store
        .apply_envelope(&raw, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect("replay apply");
    assert_eq!(replay.status, CommandApplyStatus::IdempotentReplay);
    assert_eq!(replay.event_seq, first.event_seq);
    assert_eq!(store.count_tasks().expect("count"), 1);

    let conflicting = env_bytes(&submit_env(
        "cmd-idem",
        "task-1",
        1,
        json!({ "title": "beta" }),
    ));
    let err = store
        .apply_envelope(&conflicting, NOW_MS + 2, LEGACY_STAGE_MAX_BYTES)
        .expect_err("different payload must conflict");
    assert!(matches!(err, SynoeStoreError::CommandConflict { .. }));
}

#[test]
fn duplicate_logical_work_key_creates_single_task() {
    let store = SynoeControlStore::open_in_memory().expect("open");
    let first = store
        .apply_envelope(
            &env_bytes(&submit_env(
                "cmd-1",
                "task-a",
                1,
                json!({ "logical_work_key": "due-42" }),
            )),
            NOW_MS,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect("first");
    assert!(!first.deduplicated);

    let second = store
        .apply_envelope(
            &env_bytes(&submit_env(
                "cmd-2",
                "task-b",
                1,
                json!({ "logical_work_key": "due-42" }),
            )),
            NOW_MS + 5,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect("second");
    assert!(second.deduplicated);
    assert_eq!(second.task_id, "task-a");
    assert_eq!(store.count_tasks().expect("count"), 1);
}

#[test]
fn cursor_catch_up_delta_and_snapshot_when_lagging() {
    let store = SynoeControlStore::open_in_memory()
        .expect("open")
        .with_retention_window(3)
        .expect("retention");

    for idx in 1..=7u64 {
        let raw = env_bytes(&submit_env(
            &format!("cmd-{idx}"),
            &format!("task-{idx}"),
            1,
            json!({ "logical_work_key": format!("k-{idx}") }),
        ));
        store
            .apply_envelope(&raw, NOW_MS + idx, LEGACY_STAGE_MAX_BYTES)
            .expect("apply");
    }

    match store.catch_up_events("run-1", 4).expect("delta catch up") {
        CatchUpOutcome::Delta { events, next_seq } => {
            assert_eq!(next_seq, 7);
            assert_eq!(
                events.iter().map(|e| e.event_seq).collect::<Vec<_>>(),
                vec![5, 6, 7]
            );
        }
        other => panic!("expected Delta, got {other:?}"),
    }

    match store
        .catch_up_events("run-1", 1)
        .expect("snapshot catch up")
    {
        CatchUpOutcome::SnapshotRequired {
            snapshot_seq,
            snapshot_json,
            delta_events,
            next_seq,
        } => {
            assert_eq!(snapshot_seq, 4);
            assert_eq!(next_seq, 7);
            let snap: Value = serde_json::from_str(&snapshot_json).expect("snapshot json");
            assert_eq!(snap["events_compacted"], 4);
            assert_eq!(
                delta_events.iter().map(|e| e.event_seq).collect::<Vec<_>>(),
                vec![5, 6, 7]
            );
        }
        other => panic!("expected SnapshotRequired, got {other:?}"),
    }

    let cursor = SubscriberCursor {
        subscriber_id: "sub-ui".into(),
        run_id: "run-1".into(),
        last_event_seq: 7,
        updated_at_ms: NOW_MS + 10,
    };
    store.save_cursor(&cursor).expect("save cursor");
    // Monotonic guard: saving an older seq must not regress the stored cursor.
    store
        .save_cursor(&SubscriberCursor {
            last_event_seq: 2,
            ..cursor.clone()
        })
        .expect("older cursor ignored");
    assert_eq!(
        store
            .load_cursor("sub-ui", "run-1")
            .expect("load")
            .unwrap()
            .last_event_seq,
        7
    );
}

#[test]
fn u04_stop_gate_blocks_immediately_during_lock_and_readonly_fault() {
    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("u04.sqlite");
    let rw = SynoeControlStore::open(&db).expect("open rw");
    rw.apply_envelope(
        &env_bytes(&submit_env("cmd-sub", "task-u04", 1, json!({}))),
        NOW_MS,
        LEGACY_STAGE_MAX_BYTES,
    )
    .expect("submit");

    // 1. Live exclusive SQLite lock must not block memory-first StopGate::trip_stop.
    let blocker = Connection::open(&db).expect("open blocker");
    blocker
        .execute_batch("BEGIN EXCLUSIVE;")
        .expect("hold exclusive lock");
    let gate = rw.stop_gate();
    assert!(gate.allow_send(1));
    let start = Instant::now();
    let new_gen = gate.trip_stop(2);
    assert!(start.elapsed() < Duration::from_millis(200));
    assert_eq!(new_gen, 2);
    assert!(gate.is_stopped());
    assert!(!gate.allow_send(1));
    assert!(!gate.allow_send(2));
    blocker.execute_batch("ROLLBACK;").expect("release lock");

    // 2. Read-only DB simulates storage write failure: stop still fires in memory.
    let ro = SynoeControlStore::open_read_only(&db).expect("open ro");
    let ro_gate = ro.stop_gate();
    assert!(ro_gate.allow_send(1));
    let stop_env = env_bytes(&json!({
        "protocol_version": 1,
        "project_id": "proj-synoe",
        "session_id": "sess-001",
        "goal_id": "goal-1",
        "task_id": "task-u04",
        "attempt_id": "att-1",
        "command_id": "cmd-stop-ro",
        "generation": 2,
        "kind": "stop_execution",
        "run_id": "run-1",
        "payload": { "reason": "disk_fault" },
    }));
    let err = ro
        .apply_envelope(&stop_env, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect_err("read-only write must fail");
    assert!(err.is_storage_fault());
    assert!(ro_gate.is_stopped());
    assert!(ro_gate.is_storage_faulted());
    assert!(!ro_gate.allow_send(2));

    // Clearing fault flag must NOT clear stopped.
    ro_gate.mark_storage_faulted(false);
    assert!(!ro_gate.allow_send(2));
    assert!(ro_gate.is_stopped());

    // 3. After storage recovers, backfill stop event; reopen does not auto-resume.
    let ev = rw
        .record_stop_event("run-1", "backfilled_after_fault", NOW_MS + 2)
        .expect("backfill stop");
    assert_eq!(ev.event_kind, "stop_recorded");
    assert!(rw.stop_gate().is_stopped());
    drop(ro);
    drop(rw);

    let reopened = SynoeControlStore::open(&db).expect("reopen");
    assert!(reopened.stop_gate().is_stopped());
    assert!(!reopened.stop_gate().allow_send(2));
    let report = reopened
        .recover_on_restart(NOW_MS + 3, |_| VerificationObservation::NotWritten)
        .expect("recover");
    assert!(!report.auto_consumed);
    assert_eq!(report.awaiting_resume_tasks, vec!["task-u04"]);
    assert!(reopened.stop_gate().is_stopped());
    assert!(!reopened.stop_gate().allow_send(report.new_epoch));
    // Rollback rejected on StopGate reset.
    assert!(StopGate::new(5).reset_for_new_epoch(4).is_err());
}

#[test]
fn crash_recovery_verifies_intents_and_rejects_old_generation() {
    let store = SynoeControlStore::open_in_memory().expect("open");
    for (cmd, task) in [("c1", "t-before"), ("c2", "t-after"), ("c3", "t-unknown")] {
        store
            .apply_envelope(
                &env_bytes(&submit_env(cmd, task, 1, json!({}))),
                NOW_MS,
                LEGACY_STAGE_MAX_BYTES,
            )
            .expect("submit");
    }
    let intents = [
        ("i1", "t-before", "op-before", false),
        ("i2", "t-after", "op-after", false),
        ("i3", "t-unknown", "op-unknown", true),
    ];
    for (cmd, task, op_id, unknown) in intents {
        let env = env_bytes(&json!({
            "protocol_version": 1,
            "project_id": "proj-synoe",
            "session_id": "sess-001",
            "goal_id": "goal-1",
            "task_id": task,
            "attempt_id": "att-1",
            "command_id": cmd,
            "generation": 1,
            "kind": "record_intent",
            "run_id": "run-1",
            "op_id": op_id,
            "payload": {
                "intent_kind": "file_write",
                "target_ref": format!("crates/{op_id}.rs"),
                "digest_before": HEX_ZERO,
                "unknown_pending": unknown,
            },
        }));
        store
            .apply_envelope(&env, NOW_MS, LEGACY_STAGE_MAX_BYTES)
            .expect("record intent");
    }

    let verify_calls = std::sync::Mutex::new(Vec::new());
    let report = store
        .recover_on_restart(NOW_MS + 100, |intent| {
            verify_calls
                .lock()
                .expect("lock")
                .push(intent.op_id.clone());
            match intent.op_id.as_str() {
                "op-before" => VerificationObservation::NotWritten,
                "op-after" => VerificationObservation::Applied {
                    observed_digest: HEX_A.into(),
                },
                _ => VerificationObservation::Unknown {
                    reason: "timeout_before_receipt".into(),
                },
            }
        })
        .expect("recover");

    assert_eq!(report.previous_epoch, 1);
    assert_eq!(report.new_epoch, 2);
    assert!(!report.auto_consumed);
    assert_eq!(report.verified_not_written, vec!["op-before"]);
    assert_eq!(report.verified_applied, vec!["op-after"]);
    assert_eq!(report.still_unknown_intents, vec!["op-unknown"]);
    assert_eq!(verify_calls.lock().expect("lock").len(), 3);

    // Old generation write strictly rejected after recovery.
    let stale_err = store
        .apply_envelope(
            &env_bytes(&submit_env("cmd-stale", "t-stale", 1, json!({}))),
            NOW_MS + 101,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect_err("stale gen rejected");
    assert!(matches!(stale_err, SynoeStoreError::Protocol(_)));

    // Task intents match recovery observations (no repeated writes).
    assert_eq!(
        store.get_task("t-before").expect("get").unwrap().intents["op-before"].status,
        IntentStatus::VerifiedNotWritten
    );
    assert_eq!(
        store.get_task("t-after").expect("get").unwrap().intents["op-after"].status,
        IntentStatus::VerifiedApplied
    );
    assert_eq!(
        store.get_task("t-unknown").expect("get").unwrap().intents["op-unknown"].status,
        IntentStatus::Unknown
    );
}

#[test]
fn slow_subscriber_drops_signals_without_blocking_stop() {
    let store = SynoeControlStore::open_in_memory().expect("open");
    let slow = store.notifier().register("slow-ui", 2).expect("register");

    for idx in 1..=20u64 {
        let raw = env_bytes(&submit_env(
            &format!("cmd-slow-{idx}"),
            &format!("task-slow-{idx}"),
            1,
            json!({}),
        ));
        store
            .apply_envelope(&raw, NOW_MS + idx, LEGACY_STAGE_MAX_BYTES)
            .expect("apply without blocking");
    }
    assert_eq!(slow.dropped_count(), 18);
    assert_eq!(slow.try_recv_seq(), Some(1));
    assert_eq!(slow.try_recv_seq(), Some(2));
    assert_eq!(slow.try_recv_seq(), None);

    // Stop channel remains instantaneous.
    let gate = store.stop_gate();
    let start = Instant::now();
    gate.trip_stop(2);
    assert!(start.elapsed() < Duration::from_millis(50));
    assert!(!gate.allow_send(1));

    // Slow subscriber recovers full sequence via durable SQLite cursor.
    match store.catch_up_events("run-1", 0).expect("catch up") {
        CatchUpOutcome::Delta { events, next_seq } => {
            assert_eq!(events.len(), 20);
            assert_eq!(next_seq, 20);
        }
        other => panic!("expected Delta, got {other:?}"),
    }
}

#[test]
fn artifact_only_terminal_never_sets_delivered_and_rejects_merge_contract() {
    let store = SynoeControlStore::open_in_memory().expect("open");
    store
        .apply_envelope(
            &env_bytes(&submit_env(
                "c-art",
                "task-art",
                1,
                json!({ "delivery_contract": "artifact_only" }),
            )),
            NOW_MS,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect("submit artifact");

    let export_env = env_bytes(&json!({
        "protocol_version": 1,
        "project_id": "proj-synoe",
        "session_id": "sess-001",
        "goal_id": "goal-1",
        "task_id": "task-art",
        "attempt_id": "att-1",
        "command_id": "c-exp-early",
        "generation": 1,
        "kind": "export_artifact",
        "run_id": "run-1",
        "contract_version": SYNOE_CONTRACT_VERSION,
        "candidate_digest": HEX_A,
        "payload": {
            "artifact_path": "artifacts/task-art.patch",
            "artifact_digest": HEX_C,
            "expected_target_head": "64c3fba16336aad0b892a4268ebb3afaa1a393b5",
        },
    }));
    assert!(
        store
            .apply_envelope(&export_env, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
            .is_err()
    );

    for (idx, stage) in [
        "execution_completed",
        "candidate_produced",
        "tests_passed",
        "review_passed",
        "acceptance_passed",
    ]
    .iter()
    .enumerate()
    {
        store
            .apply_envelope(
                &env_bytes(&milestone_env(
                    &format!("c-m-{idx}"),
                    "task-art",
                    1,
                    stage,
                    HEX_A,
                )),
                NOW_MS + 2 + idx as u64,
                LEGACY_STAGE_MAX_BYTES,
            )
            .expect("milestone");
    }
    let ok_export = env_bytes(&json!({
        "protocol_version": 1,
        "project_id": "proj-synoe",
        "session_id": "sess-001",
        "goal_id": "goal-1",
        "task_id": "task-art",
        "attempt_id": "att-1",
        "command_id": "c-exp-ok",
        "generation": 1,
        "kind": "export_artifact",
        "run_id": "run-1",
        "contract_version": SYNOE_CONTRACT_VERSION,
        "candidate_digest": HEX_A,
        "payload": {
            "artifact_path": "artifacts/task-art.patch",
            "artifact_digest": HEX_C,
            "expected_target_head": "64c3fba16336aad0b892a4268ebb3afaa1a393b5",
        },
    }));
    let res = store
        .apply_envelope(&ok_export, NOW_MS + 10, LEGACY_STAGE_MAX_BYTES)
        .expect("export");
    assert_eq!(res.terminal_state, "artifact_exported");
    assert_eq!(res.delivery_status, "pending");
    let rec = store.get_task("task-art").expect("get").unwrap();
    assert!(matches!(
        rec.terminal_state,
        SynoeTerminalState::ArtifactExported { .. }
    ));
    assert_ne!(rec.four_state.delivery_status, DeliveryStatus::Delivered);
}

#[test]
fn l07_overhead_preserves_none_timings_and_rejects_bodies_or_secrets() {
    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("overhead.sqlite");
    let store = SynoeControlStore::open(&db).expect("open");

    let valid = OverheadRecord {
        record_id: "ov-1".into(),
        run_id: "run-1".into(),
        task_id: "task-1".into(),
        execution_path: ExecutionPath::LightweightDev,
        planning: ComponentDecision::Skipped {
            reason: "explicit_single_file_target".into(),
        },
        memory: ComponentDecision::Skipped {
            reason: "no_cross_session_lookup".into(),
        },
        tools: ComponentDecision::Enabled {
            reason: "direct_file_edit".into(),
        },
        isolation: ComponentDecision::Enabled {
            reason: "sandboxed_worktree".into(),
        },
        verification: ComponentDecision::Enabled {
            reason: "targeted_cargo_test".into(),
        },
        durations_ms: StageDurationsMs {
            route_ms: Some(1),
            plan_ms: None,
            execute_ms: Some(42),
            verify_ms: None,
            total_ms: Some(43),
        },
        extra_planning_requests: 0,
        outbound_send_count: 1,
        content_refs: vec![HEX_B.into(), "ref:overhead-1".into()],
        created_at_ms: NOW_MS,
    };
    store.record_overhead(&valid).expect("record valid");
    let loaded = store.get_overhead("ov-1").expect("load").unwrap();
    assert_eq!(loaded, valid);
    assert_eq!(loaded.durations_ms.plan_ms, None);
    assert_eq!(loaded.durations_ms.verify_ms, None);

    // Confirm raw SQL stores NULL (never 0) for missing stage timings.
    let conn = Connection::open(&db).expect("inspect");
    let (plan_null, verify_null): (Option<i64>, Option<i64>) = conn
        .query_row(
            "SELECT plan_ms, verify_ms FROM synoe_overhead_records WHERE record_id = 'ov-1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("query raw");
    assert_eq!(plan_null, None);
    assert_eq!(verify_null, None);

    // Reject secret, prompt body, code body, tool output, and path traversal ref.
    let bad_cases = [
        (
            "ov-key",
            ComponentDecision::Enabled {
                reason: "sk-1234567890secret".into(),
            },
            vec![],
        ),
        (
            "ov-key-inline",
            ComponentDecision::Enabled {
                reason: "leaked sk-abcdefghij".into(),
            },
            vec![],
        ),
        (
            "ov-prompt",
            ComponentDecision::Enabled {
                reason: "line1\nline2".into(),
            },
            vec![],
        ),
        (
            "ov-out",
            ComponentDecision::Enabled {
                reason: "tool_output truncated".into(),
            },
            vec![],
        ),
        (
            "ov-long",
            ComponentDecision::Enabled {
                reason: "x".repeat(200),
            },
            vec![],
        ),
        (
            "ov-ref",
            ComponentDecision::Enabled {
                reason: "ok".into(),
            },
            vec!["../../secrets.toml".into()],
        ),
    ];
    for (id, planning, content_refs) in bad_cases {
        let bad = OverheadRecord {
            record_id: id.into(),
            planning,
            content_refs,
            ..valid.clone()
        };
        assert!(
            matches!(
                store.record_overhead(&bad),
                Err(SynoeStoreError::OverheadRejected { .. })
            ),
            "case {id} must be rejected"
        );
    }
    // Regression: benign IDs/reasons containing `task-1` or `disk-cache` must not false-positive on `sk-`.
    let benign = OverheadRecord {
        record_id: "ov-benign".into(),
        task_id: "task-123456789".into(),
        planning: ComponentDecision::Skipped {
            reason: "disk-cache-hit".into(),
        },
        ..valid.clone()
    };
    store
        .record_overhead(&benign)
        .expect("benign task-/disk- names must be accepted");
    assert_eq!(store.list_overhead_for_run("run-1").expect("list").len(), 2);
}

#[test]
fn contract_fixtures_valid_and_invalid_envelopes_end_to_end() {
    let valid_doc: Value = serde_json::from_str(
        &std::fs::read_to_string(fixture_path("valid_envelopes.json")).expect("read valid"),
    )
    .expect("parse valid");
    let ref_now = valid_doc["reference_now_ms"].as_u64().expect("now");
    let store = SynoeControlStore::open_in_memory().expect("open");

    for (idx, env) in valid_doc["envelopes"]
        .as_array()
        .expect("envelopes")
        .iter()
        .enumerate()
    {
        let kind = env["kind"].as_str().expect("kind");
        let task_id = env["task_id"].as_str().expect("task_id");
        let generation = env["generation"].as_u64().expect("generation");
        if matches!(
            kind,
            "record_intent" | "pause_task" | "record_acceptance" | "export_artifact"
        ) && store.get_task(task_id).expect("get").is_none()
        {
            let contract = if kind == "export_artifact" {
                "artifact_only"
            } else {
                "candidate_only"
            };
            store
                .apply_envelope(
                    &env_bytes(&submit_env(
                        &format!("seed-{idx}"),
                        task_id,
                        generation,
                        json!({ "delivery_contract": contract }),
                    )),
                    ref_now,
                    LEGACY_STAGE_MAX_BYTES,
                )
                .expect("seed task");
        }
        if matches!(kind, "record_acceptance" | "export_artifact") {
            let stages: &[&str] = if kind == "export_artifact" {
                &[
                    "execution_completed",
                    "candidate_produced",
                    "tests_passed",
                    "review_passed",
                    "acceptance_passed",
                ]
            } else {
                &[
                    "execution_completed",
                    "candidate_produced",
                    "tests_passed",
                    "review_passed",
                ]
            };
            for (s_idx, stage) in stages.iter().enumerate() {
                store
                    .apply_envelope(
                        &env_bytes(&milestone_env(
                            &format!("seed-m-{idx}-{s_idx}"),
                            task_id,
                            generation,
                            stage,
                            HEX_A,
                        )),
                        ref_now,
                        LEGACY_STAGE_MAX_BYTES,
                    )
                    .expect("seed milestone");
            }
        }
        if kind == "resume_task" {
            let cur_epoch = store.current_epoch().expect("epoch");
            for _ in cur_epoch..generation {
                store
                    .recover_on_restart(ref_now, |_| VerificationObservation::NotWritten)
                    .expect("advance epoch via recovery before resume");
            }
        }
        let res = store
            .apply_envelope(&env_bytes(env), ref_now, LEGACY_STAGE_MAX_BYTES)
            .unwrap_or_else(|e| panic!("valid fixture {idx} ({kind}) failed: {e}"));
        assert_eq!(res.status, CommandApplyStatus::Applied);
    }

    // Invalid fixture cases must all be rejected cleanly with zero persisted commands.
    let invalid_doc: Value = serde_json::from_str(
        &std::fs::read_to_string(fixture_path("invalid_envelopes.json")).expect("read invalid"),
    )
    .expect("parse invalid");
    let inv_now = invalid_doc["reference_now_ms"].as_u64().expect("now");
    for case in invalid_doc["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().expect("name");
        let min_gen = case["min_generation"].as_u64().expect("min_gen");
        let expected_err = case["expected_error"].as_str().expect("expected_error");
        let mut raw = serde_json::to_string(&case["envelope"]).expect("ser");
        if raw.contains("OVER_LIMIT_MARKER") {
            raw = raw.replace(
                "OVER_LIMIT_MARKER",
                &"x".repeat(LEGACY_STAGE_MAX_BYTES + 64),
            );
        }
        let fresh = SynoeControlStore::open_in_memory().expect("fresh");
        if min_gen > 1 {
            for _ in 1..min_gen {
                fresh
                    .recover_on_restart(inv_now, |_| VerificationObservation::NotWritten)
                    .expect("bump epoch");
            }
        }
        let err = fresh
            .apply_envelope(raw.as_bytes(), inv_now, LEGACY_STAGE_MAX_BYTES)
            .expect_err(&format!("invalid case {name} unexpectedly succeeded"));
        match err {
            SynoeStoreError::Protocol(p) => assert_eq!(p.code(), expected_err, "case {name}"),
            other => panic!("invalid case {name} returned unexpected error: {other}"),
        }
    }
}

fn auth_for_stop_fixture() -> CommandAuthorization {
    let mut allowed = BTreeSet::new();
    allowed.insert(ManagedCommandKind::StopExecution);
    CommandAuthorization {
        granted_project_id: "p1".into(),
        granted_session_id: Some("s1".into()),
        granted_goal_id: Some("g1".into()),
        granted_run_id: Some("r1".into()),
        granted_task_id: Some("t1".into()),
        granted_attempt_id: Some("a1".into()),
        allowed_commands: allowed,
        min_policy_version: 0,
        revoked: false,
    }
}

fn seed_active_t1(store: &SynoeControlStore, db_path: &std::path::Path) {
    store
        .apply_envelope(
            &env_bytes(&json!({
                "protocol_version": 1,
                "project_id": "p1",
                "session_id": "s1",
                "goal_id": "g1",
                "run_id": "r1",
                "task_id": "t1",
                "attempt_id": "a1",
                "command_id": "seed-t1",
                "generation": 7,
                "kind": "submit_task",
                "contract_version": SYNOE_CONTRACT_VERSION,
                "payload": {},
            })),
            NOW_MS,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect("seed t1");
    let mut rec = store.get_task("t1").expect("get t1").expect("t1 exists");
    ManagedTaskStateMachine::claim_executor(&mut rec, "a1", 7, false).expect("claim a1");
    let json_str = serde_json::to_string(&rec).expect("ser rec");
    let conn = Connection::open(db_path).expect("open raw");
    conn.execute(
        "UPDATE synoe_tasks SET record_json = ?1 WHERE task_id = 't1'",
        [json_str],
    )
    .expect("persist active executor");
}

fn event_count_for_run(db_path: &std::path::Path, run_id: &str) -> i64 {
    let conn = Connection::open(db_path).expect("open raw");
    conn.query_row(
        "SELECT COUNT(*) FROM synoe_events WHERE run_id = ?1",
        [run_id],
        |r| r.get(0),
    )
    .expect("count events")
}

#[test]
fn managed_v1_stop_fixture_authorized_end_to_end_reopen_and_replay_consistency() {
    let raw = std::fs::read(fixture_path("managed-v1-stop.json")).expect("read managed-v1-stop");
    assert_eq!(
        raw.len(),
        180,
        "managed-v1-stop.json must be strictly 180 bytes"
    );
    assert!(
        !raw.starts_with(&[0xEF, 0xBB, 0xBF]),
        "must not contain UTF-8 BOM"
    );
    assert!(
        !raw.ends_with(b"\n") && !raw.ends_with(b"\r"),
        "must not have trailing newline"
    );
    assert_eq!(
        axon_core::sha256_hex(&raw),
        "fbb868978e74d2fffe8daf4b5e29f0d1614fe1620287410e398e851d58fcdee8"
    );

    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("stop_fixture.sqlite");
    let store = SynoeControlStore::open(&db).expect("open");
    seed_active_t1(&store, &db);
    let auth = auth_for_stop_fixture();

    let res = store
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect("apply raw managed-v1-stop.json");
    assert_eq!(res.status, CommandApplyStatus::Applied);
    assert_eq!(res.kind, "stop_execution");
    assert_eq!(res.control_state, "stopping");
    assert!(store.stop_gate().is_stopped(), "StopGate must be tripped");
    assert!(!store.stop_gate().allow_send(7));
    assert_eq!(event_count_for_run(&db, "r1"), 2);

    let mut stopped_task = store.get_task("t1").expect("get").expect("t1");
    assert!(ManagedTaskStateMachine::can_start_or_consume(&stopped_task, 7).is_err());
    assert!(ManagedTaskStateMachine::claim_executor(&mut stopped_task, "a2", 7, false).is_err());

    // Exact replay is idempotent with zero new events.
    let replay = store
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 2, LEGACY_STAGE_MAX_BYTES)
        .expect("replay raw managed-v1-stop.json");
    assert_eq!(replay.status, CommandApplyStatus::IdempotentReplay);
    assert_eq!(replay.event_seq, res.event_seq);
    assert_eq!(event_count_for_run(&db, "r1"), 2);

    // Same command_id with different payload conflicts.
    let mut tampered: Value = serde_json::from_slice(&raw).expect("parse");
    tampered["payload"] = json!({ "reason": "tampered" });
    let err = store
        .apply_authorized_envelope(
            &env_bytes(&tampered),
            &auth,
            NOW_MS + 3,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect_err("conflict must fail");
    assert!(matches!(err, SynoeStoreError::CommandConflict { .. }));
    assert_eq!(event_count_for_run(&db, "r1"), 2);

    drop(store);
    let reopened = SynoeControlStore::open(&db).expect("reopen");
    assert!(reopened.stop_gate().is_stopped());
    assert_eq!(reopened.current_epoch().expect("epoch"), 7);
    let reopened_t1 = reopened.get_task("t1").expect("get").expect("t1");
    assert_eq!(reopened_t1.control_state.label(), "stopping");

    let consistency = reopened
        .verify_replay_consistency("r1")
        .expect("verify replay");
    assert!(consistency.consistent, "issues: {:?}", consistency.issues);
    assert_eq!(consistency.stop_events_count, 1);
    assert!(consistency.epoch_stopped);
    assert!(consistency.stop_gate_stopped);

    let conn = Connection::open(&db).expect("inspect event");
    let (ev_kind, ev_payload): (String, String) = conn
        .query_row(
            "SELECT event_kind, payload_json FROM synoe_events WHERE run_id = 'r1' AND event_seq = ?1",
            [res.event_seq as i64],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("query stop event");
    assert_eq!(ev_kind, "stop_execution");
    let payload_val: Value = serde_json::from_str(&ev_payload).expect("parse payload");
    assert_eq!(payload_val["raw_kind"], "stop");
    assert_eq!(payload_val["canonical_kind"], "stop_execution");
}

#[test]
fn managed_v1_stop_rejects_unauthorized_scope_mismatch_and_conflict_without_tripping_gate() {
    let raw = std::fs::read(fixture_path("managed-v1-stop.json")).expect("read");
    let base: Value = serde_json::from_slice(&raw).expect("parse");
    let valid_auth = auth_for_stop_fixture();

    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("stop_neg.sqlite");
    let store = SynoeControlStore::open(&db).expect("open");
    seed_active_t1(&store, &db);

    // 1. Unauthorized grants (empty / missing StopExecution / revoked).
    let mut only_submit = BTreeSet::new();
    only_submit.insert(ManagedCommandKind::SubmitTask);
    let bad_auths = [
        CommandAuthorization {
            allowed_commands: BTreeSet::new(),
            ..valid_auth.clone()
        },
        CommandAuthorization {
            allowed_commands: only_submit,
            ..valid_auth.clone()
        },
        CommandAuthorization {
            revoked: true,
            ..valid_auth.clone()
        },
    ];
    for auth in &bad_auths {
        let err = store
            .apply_authorized_envelope(&raw, auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
            .expect_err("unauthorized must fail");
        assert!(matches!(
            err,
            SynoeStoreError::Protocol(SynoeProtocolError::Unauthorized { .. })
        ));
        assert!(!store.stop_gate().is_stopped(), "must not trip StopGate");
        assert_eq!(event_count_for_run(&db, "r1"), 1);
    }

    // 2. Scope mismatches on every single identity field.
    for (field, wrong) in [
        ("project_id", "p-other"),
        ("session_id", "s-other"),
        ("goal_id", "g-other"),
        ("run_id", "r-other"),
        ("task_id", "t-other"),
        ("attempt_id", "a-other"),
    ] {
        let mut wrong_env = base.clone();
        wrong_env[field] = json!(wrong);
        let err = store
            .apply_authorized_envelope(
                &env_bytes(&wrong_env),
                &valid_auth,
                NOW_MS + 1,
                LEGACY_STAGE_MAX_BYTES,
            )
            .expect_err(&format!("mismatch on {field} must fail"));
        assert!(
            matches!(
                err,
                SynoeStoreError::Protocol(SynoeProtocolError::ScopeIdentityMismatch { .. })
            ),
            "unexpected error for {field}: {err}"
        );
        assert!(
            !store.stop_gate().is_stopped(),
            "must not trip StopGate for {field}"
        );
        assert_eq!(event_count_for_run(&db, "r1"), 1);
    }

    // 3. Version 2 and forbidden high-risk field.
    let mut ver2 = base.clone();
    ver2["protocol_version"] = json!(2);
    assert!(matches!(
        store.apply_authorized_envelope(
            &env_bytes(&ver2),
            &valid_auth,
            NOW_MS + 1,
            LEGACY_STAGE_MAX_BYTES
        ),
        Err(SynoeStoreError::Protocol(
            SynoeProtocolError::UnsupportedProtocolVersion { .. }
        ))
    ));
    let mut forbidden = base.clone();
    forbidden["payload"] = json!({ "bypass_policy": true });
    assert!(matches!(
        store.apply_authorized_envelope(
            &env_bytes(&forbidden),
            &valid_auth,
            NOW_MS + 1,
            LEGACY_STAGE_MAX_BYTES
        ),
        Err(SynoeStoreError::Protocol(
            SynoeProtocolError::ForbiddenPayloadField { .. }
        ))
    ));
    assert!(!store.stop_gate().is_stopped());

    // 4. Stale generation 6 when epoch >= 7.
    let db_gen = dir.path().join("stop_gen7.sqlite");
    let store_gen = SynoeControlStore::open(&db_gen).expect("open gen7");
    for _ in 1..7 {
        store_gen
            .recover_on_restart(NOW_MS, |_| VerificationObservation::NotWritten)
            .expect("bump epoch");
    }
    let mut stale = base.clone();
    stale["generation"] = json!(6);
    assert!(matches!(
        store_gen.apply_authorized_envelope(
            &env_bytes(&stale),
            &valid_auth,
            NOW_MS + 1,
            LEGACY_STAGE_MAX_BYTES
        ),
        Err(SynoeStoreError::Protocol(
            SynoeProtocolError::InvalidGeneration { .. }
        ))
    ));

    // 5. Conflicting command_id `c1` must NOT trip StopGate or append events.
    let db_conflict = dir.path().join("stop_conflict.sqlite");
    let store_c = SynoeControlStore::open(&db_conflict).expect("open conflict");
    store_c
        .apply_envelope(
            &env_bytes(&json!({
                "protocol_version": 1,
                "project_id": "p1",
                "session_id": "s1",
                "goal_id": "g1",
                "run_id": "r1",
                "task_id": "t1",
                "attempt_id": "a1",
                "command_id": "c1",
                "generation": 7,
                "kind": "submit_task",
                "contract_version": SYNOE_CONTRACT_VERSION,
                "payload": {},
            })),
            NOW_MS,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect("seed c1 as submit_task");
    let err = store_c
        .apply_authorized_envelope(&raw, &valid_auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect_err("conflicting c1 must fail");
    assert!(matches!(err, SynoeStoreError::CommandConflict { .. }));
    assert!(
        !store_c.stop_gate().is_stopped(),
        "conflict replay must NOT trip StopGate"
    );
    assert_eq!(event_count_for_run(&db_conflict, "r1"), 1);
}

#[test]
fn u04_write_lock_closes_stop_gate_before_unlock_with_zero_post_close_sends() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::thread;

    let raw = std::fs::read(fixture_path("managed-v1-stop.json")).expect("read fixture");
    assert_eq!(raw.len(), 180);
    assert!(!raw.starts_with(&[0xEF, 0xBB, 0xBF]));
    assert!(!raw.ends_with(b"\n") && !raw.ends_with(b"\r"));
    assert_eq!(
        axon_core::sha256_hex(&raw),
        "fbb868978e74d2fffe8daf4b5e29f0d1614fe1620287410e398e851d58fcdee8"
    );

    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("u04_lock.sqlite");
    {
        let init = SynoeControlStore::open(&db).expect("init open");
        seed_active_t1(&init, &db);
        let raw_conn = Connection::open(&db).expect("open raw");
        raw_conn
            .execute(
                "INSERT INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, 7, 0, 0)
                 ON CONFLICT(id) DO UPDATE SET epoch = 7, stopped = 0, updated_at_ms = 0",
                [],
            )
            .expect("init epoch 7 stopped=0");
    }

    let store = SynoeControlStore::open(&db).expect("reopen rw");
    let gate = store.stop_gate();
    assert!(gate.allow_send(7), "gate must start open at epoch 7");

    let t0 = Instant::now();
    let (lock_tx, lock_rx) = mpsc::channel::<u128>();
    let (stop_started_tx, stop_started_rx) = mpsc::channel::<()>();
    let (released_tx, released_rx) = mpsc::channel::<u128>();
    let db_lock = db.clone();
    let locker = thread::spawn(move || {
        let conn = Connection::open(&db_lock).expect("open blocker");
        conn.execute_batch("PRAGMA busy_timeout = 5000; BEGIN IMMEDIATE;")
            .expect("acquire immediate lock");
        let acquired_ms = t0.elapsed().as_millis();
        lock_tx.send(acquired_ms).expect("send lock acquired");
        stop_started_rx.recv().expect("wait stop submitted");
        thread::sleep(Duration::from_millis(850));
        conn.execute_batch("COMMIT;").expect("release lock");
        released_tx
            .send(t0.elapsed().as_millis())
            .expect("send lock released");
    });

    let lock_acquired_ms = lock_rx.recv().expect("lock acquired");
    let stop_done = Arc::new(AtomicBool::new(false));
    let gate_closed_ms = Arc::new(std::sync::Mutex::new(None::<u128>));
    let observed_pending_stage = Arc::new(AtomicBool::new(false));
    let post_close_sends = Arc::new(AtomicUsize::new(0));
    let gate_obs = gate.clone();
    let stop_done_obs = Arc::clone(&stop_done);
    let gate_closed_obs = Arc::clone(&gate_closed_ms);
    let pending_obs = Arc::clone(&observed_pending_stage);
    let post_sends_obs = Arc::clone(&post_close_sends);
    let observer = thread::spawn(move || {
        while !stop_done_obs.load(Ordering::SeqCst) {
            if !gate_obs.allow_send(7) {
                let mut slot = gate_closed_obs.lock().expect("lock");
                if slot.is_none() {
                    *slot = Some(t0.elapsed().as_millis());
                }
                if gate_obs.stop_stage() == StopStage::SendClosedPendingPersist
                    && gate_obs.is_stop_accepted()
                    && gate_obs.is_send_closed()
                    && !gate_obs.is_stop_persisted()
                {
                    pending_obs.store(true, Ordering::SeqCst);
                }
                // Simulate outbound sender checking StopGate before every send.
                if gate_obs.allow_send(7) {
                    post_sends_obs.fetch_add(1, Ordering::SeqCst);
                }
                thread::sleep(Duration::from_millis(5));
            } else {
                thread::sleep(Duration::from_millis(1));
            }
        }
    });

    let stop_submitted_ms = t0.elapsed().as_millis();
    stop_started_tx.send(()).expect("notify stop submitted");
    let auth = auth_for_stop_fixture();
    let res = store
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect("stop should commit after lock releases");
    let committed_ms = t0.elapsed().as_millis();
    stop_done.store(true, Ordering::SeqCst);

    let lock_released_ms = released_rx.recv().expect("lock released");
    locker.join().expect("locker join");
    observer.join().expect("observer join");

    let closed_ms = gate_closed_ms
        .lock()
        .expect("lock")
        .expect("gate must close");
    let sends_after_close = post_close_sends.load(Ordering::SeqCst);
    eprintln!(
        "lock_acquired_ms={lock_acquired_ms} stop_submitted_ms={stop_submitted_ms} gate_closed_ms={closed_ms} lock_released_ms={lock_released_ms} committed_ms={committed_ms} post_close_sends={sends_after_close}"
    );
    assert!(
        closed_ms < lock_released_ms,
        "StopGate closed at {closed_ms}ms >= lock_released_ms {lock_released_ms}ms"
    );
    assert!(
        closed_ms.saturating_sub(stop_submitted_ms) < 200,
        "StopGate close latency {}ms >= 200ms",
        closed_ms.saturating_sub(stop_submitted_ms)
    );
    assert!(
        observed_pending_stage.load(Ordering::SeqCst),
        "must observe SendClosedPendingPersist before lock release"
    );
    assert_eq!(sends_after_close, 0);
    assert_eq!(gate.stop_stage(), StopStage::Persisted);
    assert!(gate.is_stop_persisted());
    assert_eq!(res.status, CommandApplyStatus::Applied);
    assert_eq!(res.kind, "stop_execution");
    assert_eq!(res.control_state, "stopping");

    let replay = store
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 2, LEGACY_STAGE_MAX_BYTES)
        .expect("exact replay");
    assert_eq!(replay.status, CommandApplyStatus::IdempotentReplay);
    assert_eq!(replay.event_seq, res.event_seq);
    assert_eq!(event_count_for_run(&db, "r1"), 2);

    drop(store);
    let reopened = SynoeControlStore::open(&db).expect("reopen");
    assert!(reopened.stop_gate().is_stopped());
    assert!(!reopened.stop_gate().allow_send(7));
    assert_eq!(reopened.stop_gate().stop_stage(), StopStage::Persisted);
    let report = reopened.verify_replay_consistency("r1").expect("replay");
    assert!(report.consistent, "issues: {:?}", report.issues);
    assert_eq!(report.stop_events_count, 1);
}

#[test]
fn u04_write_lock_rejects_unauthorized_identity_stale_conflict_without_closing_gate() {
    use std::sync::mpsc;
    use std::thread;

    let raw = std::fs::read(fixture_path("managed-v1-stop.json")).expect("read fixture");
    let base: Value = serde_json::from_slice(&raw).expect("parse fixture");
    let valid_auth = auth_for_stop_fixture();

    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("u04_lock_reject.sqlite");
    {
        let init = SynoeControlStore::open(&db).expect("init");
        seed_active_t1(&init, &db);
        let raw_conn = Connection::open(&db).expect("raw");
        raw_conn
            .execute(
                "INSERT INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, 7, 0, 0)
                 ON CONFLICT(id) DO UPDATE SET epoch = 7, stopped = 0, updated_at_ms = 0",
                [],
            )
            .expect("epoch 7");
    }

    let store = SynoeControlStore::open(&db).expect("open rw");
    let gate = store.stop_gate();
    assert!(gate.allow_send(7));
    assert_eq!(gate.stop_stage(), StopStage::Active);

    let (lock_tx, lock_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let db_lock = db.clone();
    let locker = thread::spawn(move || {
        let conn = Connection::open(&db_lock).expect("blocker");
        conn.execute_batch("PRAGMA busy_timeout = 5000; BEGIN IMMEDIATE;")
            .expect("lock");
        lock_tx.send(()).expect("locked");
        done_rx.recv().expect("wait done");
        conn.execute_batch("COMMIT;").expect("unlock");
    });
    lock_rx.recv().expect("lock acquired");

    let mut only_submit = BTreeSet::new();
    only_submit.insert(ManagedCommandKind::SubmitTask);
    let revoked_auth = CommandAuthorization {
        revoked: true,
        ..valid_auth.clone()
    };
    let missing_stop_auth = CommandAuthorization {
        allowed_commands: only_submit,
        ..valid_auth.clone()
    };
    for bad_auth in [&revoked_auth, &missing_stop_auth] {
        assert!(matches!(
            store.apply_authorized_envelope(&raw, bad_auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES),
            Err(SynoeStoreError::Protocol(
                SynoeProtocolError::Unauthorized { .. }
            ))
        ));
        assert!(gate.allow_send(7));
        assert_eq!(gate.stop_stage(), StopStage::Active);
    }

    for (field, wrong) in [
        ("project_id", "p-x"),
        ("session_id", "s-x"),
        ("task_id", "t-x"),
        ("attempt_id", "a-x"),
    ] {
        let mut wrong_env = base.clone();
        wrong_env[field] = json!(wrong);
        assert!(matches!(
            store.apply_authorized_envelope(
                &env_bytes(&wrong_env),
                &valid_auth,
                NOW_MS + 1,
                LEGACY_STAGE_MAX_BYTES
            ),
            Err(SynoeStoreError::Protocol(
                SynoeProtocolError::ScopeIdentityMismatch { .. }
            ))
        ));
        assert!(gate.allow_send(7));
        assert_eq!(gate.stop_stage(), StopStage::Active);
    }

    let mut stale = base.clone();
    stale["generation"] = json!(6);
    assert!(matches!(
        store.apply_authorized_envelope(
            &env_bytes(&stale),
            &valid_auth,
            NOW_MS + 1,
            LEGACY_STAGE_MAX_BYTES
        ),
        Err(SynoeStoreError::Protocol(
            SynoeProtocolError::InvalidGeneration { .. }
        ))
    ));
    assert!(gate.allow_send(7));
    assert_eq!(gate.stop_stage(), StopStage::Active);

    done_tx.send(()).expect("release lock");
    locker.join().expect("locker join");
    assert_eq!(
        store
            .get_task("t1")
            .expect("get")
            .unwrap()
            .control_state
            .label(),
        "ready"
    );

    // Conflict command_id `c1` under an active write lock must also reject without closing gate.
    let db_c = dir.path().join("u04_lock_conflict.sqlite");
    {
        let init_c = SynoeControlStore::open(&db_c).expect("open c");
        init_c
            .apply_envelope(
                &env_bytes(&json!({
                    "protocol_version": 1,
                    "project_id": "p1",
                    "session_id": "s1",
                    "goal_id": "g1",
                    "run_id": "r1",
                    "task_id": "t1",
                    "attempt_id": "a1",
                    "command_id": "c1",
                    "generation": 7,
                    "kind": "submit_task",
                    "contract_version": SYNOE_CONTRACT_VERSION,
                    "payload": {},
                })),
                NOW_MS,
                LEGACY_STAGE_MAX_BYTES,
            )
            .expect("seed c1");
        let raw_conn = Connection::open(&db_c).expect("raw c");
        raw_conn
            .execute(
                "INSERT INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, 7, 0, 0)
                 ON CONFLICT(id) DO UPDATE SET epoch = 7, stopped = 0, updated_at_ms = 0",
                [],
            )
            .expect("epoch 7 c");
    }
    let store_c = SynoeControlStore::open(&db_c).expect("reopen c");
    assert!(store_c.stop_gate().allow_send(7));
    assert_eq!(store_c.stop_gate().stop_stage(), StopStage::Active);
    let (ltx, lrx) = mpsc::channel::<()>();
    let (dtx, drx) = mpsc::channel::<()>();
    let db_cl = db_c.clone();
    let locker_c = thread::spawn(move || {
        let conn = Connection::open(&db_cl).expect("blocker c");
        conn.execute_batch("PRAGMA busy_timeout = 5000; BEGIN IMMEDIATE;")
            .expect("lock c");
        ltx.send(()).expect("locked c");
        drx.recv().expect("wait c");
        conn.execute_batch("COMMIT;").expect("unlock c");
    });
    lrx.recv().expect("locked c");
    let err = store_c
        .apply_authorized_envelope(&raw, &valid_auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect_err("conflict must fail");
    assert!(matches!(err, SynoeStoreError::CommandConflict { .. }));
    assert!(store_c.stop_gate().allow_send(7));
    assert_eq!(store_c.stop_gate().stop_stage(), StopStage::Active);
    dtx.send(()).expect("release c");
    locker_c.join().expect("join c");
    assert_eq!(event_count_for_run(&db_c, "r1"), 1);
}

#[test]
fn u04_stop_persistence_fault_retains_halt_backfills_once_and_reopen_no_auto_consume() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let raw = std::fs::read(fixture_path("managed-v1-stop.json")).expect("read fixture");
    let auth = auth_for_stop_fixture();
    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("u04_fault_backfill.sqlite");
    {
        let init = SynoeControlStore::open(&db).expect("init");
        seed_active_t1(&init, &db);
        let raw_conn = Connection::open(&db).expect("raw");
        raw_conn
            .execute(
                "INSERT INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, 7, 0, 0)
                 ON CONFLICT(id) DO UPDATE SET epoch = 7, stopped = 0, updated_at_ms = 0",
                [],
            )
            .expect("epoch 7");
    }

    let ro = SynoeControlStore::open_read_only(&db).expect("open ro");
    let ro_gate = ro.stop_gate();
    assert!(ro_gate.allow_send(7));
    let err = ro
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect_err("read-only must fail persistence");
    assert!(err.is_storage_fault());
    assert_eq!(
        ro_gate.stop_stage(),
        StopStage::SendClosedPersistenceFaulted
    );
    assert!(ro_gate.is_stop_accepted());
    assert!(ro_gate.is_send_closed());
    assert!(!ro_gate.is_stop_persisted());
    let post_close_sends = AtomicUsize::new(0);
    for _ in 0..10 {
        if ro_gate.allow_send(7) {
            post_close_sends.fetch_add(1, Ordering::SeqCst);
        }
    }
    assert_eq!(post_close_sends.load(Ordering::SeqCst), 0);
    drop(ro);

    // Recover writable handle, reconcile pending stop exactly once.
    let rw = SynoeControlStore::open(&db).expect("open rw");
    rw.stop_gate().accept_stop_and_close_send(7);
    rw.stop_gate().mark_storage_faulted(true);
    let backfilled = rw
        .reconcile_pending_stop("r1", Some("c1"), "recovered_from_ro_fault", NOW_MS + 2)
        .expect("backfill stop")
        .expect("first backfill must write one event");
    assert_eq!(backfilled.event_kind, "stop_recorded");
    assert_eq!(rw.stop_gate().stop_stage(), StopStage::Persisted);
    assert!(rw.stop_gate().is_stop_persisted());
    assert!(!rw.stop_gate().is_storage_faulted());
    assert!(rw.stop_gate().is_stopped());
    assert!(!rw.stop_gate().allow_send(7));

    let dup = rw
        .reconcile_pending_stop("r1", Some("c1"), "recovered_from_ro_fault", NOW_MS + 3)
        .expect("repeat backfill");
    assert!(
        dup.is_none(),
        "second reconcile must not emit duplicate stop event"
    );
    drop(rw);

    let reopened = SynoeControlStore::open(&db).expect("reopen");
    assert!(!reopened.stop_gate().allow_send(7));
    assert!(reopened.stop_gate().is_stopped());
    let consistency = reopened
        .verify_replay_consistency("r1")
        .expect("consistency");
    assert!(consistency.consistent, "issues: {:?}", consistency.issues);
    assert_eq!(consistency.stop_events_count, 1);
    let rec_report = reopened
        .recover_on_restart(NOW_MS + 4, |_| VerificationObservation::NotWritten)
        .expect("recover");
    assert!(!rec_report.auto_consumed);
    assert_eq!(rec_report.awaiting_resume_tasks, vec!["t1"]);
    assert!(!reopened.stop_gate().allow_send(rec_report.new_epoch));
}

#[test]
fn u04_busy_timeout_reconcile_persists_command_stops_task_and_replays_idempotently() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;

    let raw = std::fs::read(fixture_path("managed-v1-stop.json")).expect("read fixture");
    assert_eq!(raw.len(), 180);
    assert_eq!(
        axon_core::sha256_hex(&raw),
        "fbb868978e74d2fffe8daf4b5e29f0d1614fe1620287410e398e851d58fcdee8"
    );
    let auth = auth_for_stop_fixture();

    let dir = tempdir().expect("tempdir");
    let db = dir.path().join("u04_busy_timeout.sqlite");
    {
        let init = SynoeControlStore::open(&db).expect("init");
        seed_active_t1(&init, &db);
        let raw_conn = Connection::open(&db).expect("raw");
        raw_conn
            .execute(
                "INSERT INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, 7, 0, 0)
                 ON CONFLICT(id) DO UPDATE SET epoch = 7, stopped = 0, updated_at_ms = 0",
                [],
            )
            .expect("epoch 7");
    }

    let store = SynoeControlStore::open(&db).expect("open rw");
    let gate = store.stop_gate();
    assert!(gate.allow_send(7));

    // Hold BEGIN IMMEDIATE beyond busy_timeout (5000ms) without shortening busy_timeout.
    let (lock_tx, lock_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let db_lock = db.clone();
    let locker = thread::spawn(move || {
        let conn = Connection::open(&db_lock).expect("blocker");
        conn.execute_batch("PRAGMA busy_timeout = 5000; BEGIN IMMEDIATE;")
            .expect("lock");
        lock_tx.send(()).expect("locked");
        thread::sleep(Duration::from_millis(5350));
        conn.execute_batch("COMMIT;").expect("unlock");
        release_tx.send(()).expect("released");
    });
    lock_rx.recv().expect("wait locked");

    let err = store
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 1, LEGACY_STAGE_MAX_BYTES)
        .expect_err("must hit busy timeout");
    assert!(err.is_storage_fault(), "expected storage fault, got {err}");
    assert!(!gate.allow_send(7));
    assert_eq!(gate.stop_stage(), StopStage::SendClosedPersistenceFaulted);
    let post_close_sends = AtomicUsize::new(0);
    for _ in 0..8 {
        if gate.allow_send(7) {
            post_close_sends.fetch_add(1, Ordering::SeqCst);
        }
    }
    assert_eq!(post_close_sends.load(Ordering::SeqCst), 0);

    release_rx.recv().expect("wait lock released");
    locker.join().expect("locker join");

    let backfilled = store
        .reconcile_pending_stop("r1", Some("c1"), "recovered_from_busy_timeout", NOW_MS + 10)
        .expect("reconcile")
        .expect("first reconcile must persist stop_recorded");
    assert_eq!(backfilled.event_seq, 2);
    assert_eq!(backfilled.event_kind, "stop_recorded");
    assert_eq!(gate.stop_stage(), StopStage::Persisted);

    let dup_reconcile = store
        .reconcile_pending_stop("r1", Some("c1"), "recovered_from_busy_timeout", NOW_MS + 11)
        .expect("second reconcile");
    assert!(dup_reconcile.is_none());

    let conn = Connection::open(&db).expect("inspect db");
    let c1_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM synoe_commands WHERE command_id = 'c1'",
            [],
            |r| r.get(0),
        )
        .expect("count c1");
    assert_eq!(
        c1_count, 1,
        "reconcile must persist synoe_commands row for c1"
    );

    let t1 = store.get_task("t1").expect("get t1").expect("t1 exists");
    assert_eq!(
        t1.control_state.label(),
        "stopping",
        "reconcile must transition t1 to stopping"
    );

    // Exact replay of raw c1 must be IdempotentReplay with zero new events.
    let replay = store
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 12, LEGACY_STAGE_MAX_BYTES)
        .expect("replay raw c1");
    assert_eq!(replay.status, CommandApplyStatus::IdempotentReplay);
    assert_eq!(replay.event_seq, 2);
    assert_eq!(event_count_for_run(&db, "r1"), 2);

    // Tampered c1 payload must conflict (exact request_sha256 from PendingStopCommand).
    let mut tampered: Value = serde_json::from_slice(&raw).expect("parse");
    tampered["payload"] = json!({ "reason": "tampered" });
    let conflict_err = store
        .apply_authorized_envelope(
            &env_bytes(&tampered),
            &auth,
            NOW_MS + 13,
            LEGACY_STAGE_MAX_BYTES,
        )
        .expect_err("tampered c1 must conflict");
    assert!(matches!(
        conflict_err,
        SynoeStoreError::CommandConflict { .. }
    ));

    drop(store);
    let reopened = SynoeControlStore::open(&db).expect("reopen");
    let replay2 = reopened
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 14, LEGACY_STAGE_MAX_BYTES)
        .expect("reopen replay raw c1");
    assert_eq!(replay2.status, CommandApplyStatus::IdempotentReplay);
    assert_eq!(replay2.event_seq, 2);
    assert_eq!(
        reopened
            .get_task("t1")
            .expect("get")
            .unwrap()
            .control_state
            .label(),
        "stopping"
    );
    let report = reopened.verify_replay_consistency("r1").expect("verify");
    assert!(report.consistent, "issues: {:?}", report.issues);
    assert_eq!(report.stop_events_count, 1);

    // Fallback cross-handle path (no in-memory PendingStopCommand): must also stop t1 & persist c1.
    let db_no_pending = dir.path().join("u04_no_pending.sqlite");
    {
        let init_np = SynoeControlStore::open(&db_no_pending).expect("init np");
        seed_active_t1(&init_np, &db_no_pending);
        let raw_conn = Connection::open(&db_no_pending).expect("raw np");
        raw_conn
            .execute(
                "INSERT INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, 7, 0, 0)
                 ON CONFLICT(id) DO UPDATE SET epoch = 7, stopped = 0, updated_at_ms = 0",
                [],
            )
            .expect("epoch 7 np");
    }
    let rw_np = SynoeControlStore::open(&db_no_pending).expect("open np");
    rw_np.stop_gate().accept_stop_and_close_send(7);
    rw_np.stop_gate().mark_storage_faulted(true);
    let ev_np = rw_np
        .reconcile_pending_stop("r1", Some("c1"), "cross_handle_backfill", NOW_MS + 20)
        .expect("np reconcile")
        .expect("np must write event");
    assert_eq!(ev_np.event_seq, 2);
    assert_eq!(
        rw_np
            .get_task("t1")
            .expect("get np")
            .unwrap()
            .control_state
            .label(),
        "stopping"
    );
    let replay_np = rw_np
        .apply_authorized_envelope(&raw, &auth, NOW_MS + 21, LEGACY_STAGE_MAX_BYTES)
        .expect("np replay c1");
    assert_eq!(replay_np.status, CommandApplyStatus::IdempotentReplay);
    assert_eq!(replay_np.event_seq, 2);
    let rep_np = rw_np.verify_replay_consistency("r1").expect("verify np");
    assert!(rep_np.consistent, "issues: {:?}", rep_np.issues);
    assert_eq!(rep_np.stop_events_count, 1);
}
