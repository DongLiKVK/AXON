//! S12 regression tests for the `dispatch_log` anti-split-brain state-machine guard (P0-06).

use axon_store::{
    SqliteStore, StageTimings, StoreError, StoredDispatchFinish, StoredDispatchStart,
    StoredDispatchVerification, VerificationOutcome,
};

fn seed_start(store: &SqliteStore, request_id: &str) {
    store
        .record_dispatch_start(&StoredDispatchStart {
            request_id,
            backend_kind: "cli",
            slot_id: "slot-s12",
            family: "gemini",
            model: "gemini-test",
            cost_tier: "free_pool",
            created_at_ms: 1_000,
            run_id: None,
            logical_task_id: None,
            task_id: None,
            attempt_id: None,
            reservation_id: None,
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
            task_profile_key: None,
        })
        .expect("record start");
}

fn finish_with_status(store: &SqliteStore, request_id: &str, status: &str) {
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id,
            status,
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: 270_000,
            error_code: (status != "completed").then_some(status),
            finished_at_ms: 271_000,
            empty_output: status == "empty_output",
            failure_class: (status != "completed").then_some("transient"),
            failure_reason: (status != "completed").then_some(status),
            timings: StageTimings::default(),
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .expect("record finish");
}

#[test]
fn rejects_verified_ok_on_non_completed_and_running_dispatch_rows() {
    let store = SqliteStore::open_in_memory().expect("open in memory");

    seed_start(&store, "req-running");
    let running_err = store
        .record_dispatch_verification(
            "req-running",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(3),
                baseline_tests_run: Some(3),
                verify_ms: Some(10),
            },
        )
        .expect_err("running row must reject verified_ok");
    assert!(matches!(
        running_err,
        StoreError::InvalidStateTransition {
            ref request_id,
            ref from_status,
            ref attempted_outcome,
        } if request_id == "req-running" && from_status == "running" && attempted_outcome == "verified_ok"
    ));

    for bad_status in [
        "timeout",
        "failed",
        "cancelled",
        "empty_output",
        "truncated",
        "blocked_l0",
    ] {
        let rid = format!("req-{bad_status}");
        seed_start(&store, &rid);
        finish_with_status(&store, &rid, bad_status);

        let err = store
            .record_dispatch_verification(
                &rid,
                &StoredDispatchVerification {
                    outcome: VerificationOutcome::VerifiedOk,
                    failure_signature: None,
                    tests_run: Some(8),
                    baseline_tests_run: Some(8),
                    verify_ms: Some(42),
                },
            )
            .expect_err("non-completed terminal row must reject verified_ok");
        assert!(matches!(
            err,
            StoreError::InvalidStateTransition {
                ref request_id,
                ref from_status,
                ref attempted_outcome,
            } if request_id == &rid && from_status == bad_status && attempted_outcome == "verified_ok"
        ));

        let row = store
            .recent_dispatches(50)
            .expect("query recent")
            .into_iter()
            .find(|r| r.request_id == rid)
            .expect("row present");
        assert_eq!(row.status, bad_status);
        assert_eq!(row.verification_outcome, "unverified");
    }
}

#[test]
fn allows_verified_ok_on_completed_and_blocks_reverse_timeout_overwrite() {
    let store = SqliteStore::open_in_memory().expect("open in memory");
    seed_start(&store, "req-ok");
    finish_with_status(&store, "req-ok", "completed");

    let updated = store
        .record_dispatch_verification(
            "req-ok",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(12),
                baseline_tests_run: Some(12),
                verify_ms: Some(120),
            },
        )
        .expect("completed row accepts verified_ok");
    assert!(updated);

    let reverse_err = store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req-ok",
            status: "timeout",
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: 270_000,
            error_code: Some("timeout"),
            finished_at_ms: 271_000,
            empty_output: false,
            failure_class: Some("transient"),
            failure_reason: Some("timeout"),
            timings: StageTimings::default(),
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .expect_err("must not overwrite verified_ok row with timeout");
    assert!(matches!(
        reverse_err,
        StoreError::InvalidStateTransition {
            ref request_id,
            ref from_status,
            ref attempted_outcome,
        } if request_id == "req-ok" && from_status == "verified_ok" && attempted_outcome == "timeout"
    ));

    let row = store
        .recent_dispatches(10)
        .expect("query recent")
        .into_iter()
        .find(|r| r.request_id == "req-ok")
        .expect("row present");
    assert_eq!(row.status, "completed");
    assert_eq!(row.verification_outcome, "verified_ok");
}

#[test]
fn non_verified_ok_diagnostics_remain_allowed_and_missing_row_returns_false() {
    let store = SqliteStore::open_in_memory().expect("open in memory");
    seed_start(&store, "req-timeout-diag");
    finish_with_status(&store, "req-timeout-diag", "timeout");

    let recorded = store
        .record_dispatch_verification(
            "req-timeout-diag",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifyFailed,
                failure_signature: Some("timed_out_dirty_tree"),
                tests_run: Some(2),
                baseline_tests_run: Some(4),
                verify_ms: Some(90),
            },
        )
        .expect("diagnostic verify_failed allowed on timeout row");
    assert!(recorded);

    let missing = store
        .record_dispatch_verification(
            "req-does-not-exist",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: None,
                baseline_tests_run: None,
                verify_ms: None,
            },
        )
        .expect("missing row returns Ok(false)");
    assert!(!missing);
}
