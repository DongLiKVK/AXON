//! Integration tests for strictly read-only `axon inspect --trace-bundle --json`.

use std::fs;
use std::process::Command;

use axon_core::sha256_hex;
use axon_store::{
    NewNegativeResult, SqliteStore, StageTimings, StoredDispatchFinish, StoredDispatchStart,
    StoredDispatchVerification, VerificationOutcome,
};
use serde_json::Value;
use tempfile::TempDir;

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

fn assert_no_secret_in_json(val: &Value, forbidden: &[&str]) {
    match val {
        Value::String(s) => {
            for secret in forbidden {
                assert!(
                    !s.contains(secret),
                    "JSON string value leaked `{secret}`: {s}"
                );
            }
        }
        Value::Array(arr) => {
            for item in arr {
                assert_no_secret_in_json(item, forbidden);
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                for secret in forbidden {
                    assert!(!k.contains(secret), "JSON key leaked `{secret}`: {k}");
                }
                assert_no_secret_in_json(v, forbidden);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

#[test]
fn trace_bundle_aggregates_new_db_redacts_secrets_and_preserves_db_hash() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("trace_bundle.db");

    let fake_sk = ["sk-", "projLeakTest123456"].concat();
    let fake_bearer = ["Bearer ", "BEARERLEAK999"].concat();
    let fake_tk = ["tk_", "internal987654"].concat();
    let fake_mdcg = ["mdcg1.", "tok987654"].concat();

    let store = SqliteStore::open(&db).unwrap();

    // run_a / req-1: verified_ok, known cache split (prompt=100, cached=60, completion=20), prefix abc123
    store
        .record_dispatch_start(&StoredDispatchStart {
            request_id: "req-1",
            backend_kind: "openai_compat",
            slot_id: "slot-a",
            family: "openai",
            model: "m1",
            cost_tier: "free_pool",
            created_at_ms: 1_000,
            run_id: Some("run_a"),
            logical_task_id: Some("lt-1"),
            task_id: Some("t1"),
            attempt_id: Some("a1"),
            reservation_id: Some("r1"),
            prefix_hash: Some("abc123"),
            prefix_bytes: 512,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: Some("primary"),
            routing_snapshot_sha256: Some("snap1"),
            task_profile_key: Some("writer_js"),
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req-1",
            status: "completed",
            prompt_tokens: Some(100),
            completion_tokens: Some(20),
            total_tokens: Some(120),
            cached_prompt_tokens: Some(60),
            finish_reason: Some("stop"),
            cost_known: true,
            cost_unit: Some("offline_units"),
            cost_amount: Some(1),
            latency_ms: 165,
            error_code: None,
            finished_at_ms: 1_165,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            timings: StageTimings {
                queue_wait_ms: 10,
                worktree_ms: 20,
                llm_wait_ms: 100,
                verify_ms: 30,
                teardown_ms: 5,
            },
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
    store
        .record_dispatch_verification(
            "req-1",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(4),
                baseline_tests_run: Some(4),
                verify_ms: Some(30),
            },
        )
        .unwrap();

    // run_a / req-2: verify_failed, unknown cache split (prompt=80, cached=None, completion=10), repeated prefix abc123
    store
        .record_dispatch_start(&StoredDispatchStart {
            request_id: "req-2",
            backend_kind: "openai_compat",
            slot_id: "slot-a",
            family: "openai",
            model: "m1",
            cost_tier: "free_pool",
            created_at_ms: 2_000,
            run_id: Some("run_a"),
            logical_task_id: Some("lt-1"),
            task_id: Some("t1"),
            attempt_id: Some("a2"),
            reservation_id: Some("r2"),
            prefix_hash: Some("abc123"),
            prefix_bytes: 512,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: Some("retry"),
            routing_snapshot_sha256: Some("snap1"),
            task_profile_key: Some("writer_js"),
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req-2",
            status: "completed",
            prompt_tokens: Some(80),
            completion_tokens: Some(10),
            total_tokens: Some(90),
            cached_prompt_tokens: None,
            finish_reason: Some("stop"),
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: 475,
            error_code: None,
            finished_at_ms: 2_475,
            empty_output: false,
            failure_class: Some("capability"),
            failure_reason: Some("verify_failed"),
            timings: StageTimings {
                queue_wait_ms: 30,
                worktree_ms: 40,
                llm_wait_ms: 300,
                verify_ms: 90,
                teardown_ms: 15,
            },
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
    store
        .record_dispatch_verification(
            "req-2",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifyFailed,
                failure_signature: Some("assert_eq failed"),
                tests_run: Some(4),
                baseline_tests_run: Some(4),
                verify_ms: Some(90),
            },
        )
        .unwrap();

    // run_a / req-3: reward_tamper with injected fake secrets in error_code, routing_reason, and raw failure_signature
    let routing_secret = format!("escalated {fake_tk} {fake_mdcg}");
    store
        .record_dispatch_start(&StoredDispatchStart {
            request_id: "req-3",
            backend_kind: "openai_compat",
            slot_id: "slot-b",
            family: "openai",
            model: "m2",
            cost_tier: "free_pool",
            created_at_ms: 3_000,
            run_id: Some("run_a"),
            logical_task_id: Some("lt-2"),
            task_id: Some("t2"),
            attempt_id: Some("a1"),
            reservation_id: Some("r3"),
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 1,
            redaction_categories: Some("bearer_token"),
            routing_reason: Some(&routing_secret),
            routing_snapshot_sha256: Some("snap2"),
            task_profile_key: Some("writer_js"),
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req-3",
            status: "completed",
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: Some("stop"),
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: 365,
            error_code: Some(&fake_bearer),
            finished_at_ms: 3_365,
            empty_output: false,
            failure_class: Some("capability"),
            failure_reason: Some("verify_failed"),
            timings: StageTimings {
                queue_wait_ms: 20,
                worktree_ms: 60,
                llm_wait_ms: 200,
                verify_ms: 60,
                teardown_ms: 25,
            },
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: Some(&routing_secret),
            routing_snapshot_sha256: None,
        })
        .unwrap();
    store
        .record_dispatch_verification(
            "req-3",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::RewardTamper,
                failure_signature: Some("placeholder"),
                tests_run: Some(1),
                baseline_tests_run: Some(4),
                verify_ms: Some(60),
            },
        )
        .unwrap();
    let raw_sig_sql = format!(
        "UPDATE dispatch_log SET failure_signature = 'tamper {fake_sk}' WHERE request_id = 'req-3'"
    );
    store.execute_raw_sql_for_test(&raw_sig_sql).unwrap();

    // run_b / req-4: readonly, unverified, all cache/completion unknown (must stay null, never 0!)
    store
        .record_dispatch_start(&StoredDispatchStart {
            request_id: "req-4",
            backend_kind: "openai_compat",
            slot_id: "slot-r",
            family: "openai",
            model: "m3",
            cost_tier: "free_pool",
            created_at_ms: 4_000,
            run_id: Some("run_b"),
            logical_task_id: Some("lt-3"),
            task_id: Some("t3"),
            attempt_id: Some("a1"),
            reservation_id: Some("r4"),
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: Some("readonly_pick"),
            routing_snapshot_sha256: Some("snap3"),
            task_profile_key: Some("readonly"),
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req-4",
            status: "completed",
            prompt_tokens: Some(50),
            completion_tokens: None,
            total_tokens: Some(50),
            cached_prompt_tokens: None,
            finish_reason: Some("stop"),
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: 65,
            error_code: None,
            finished_at_ms: 4_065,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            timings: StageTimings {
                queue_wait_ms: 7,
                worktree_ms: 0,
                llm_wait_ms: 55,
                verify_ms: 0,
                teardown_ms: 3,
            },
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();

    // negative_results row containing all four fake secret tokens separated by spaces
    let neg_summary = format!("boom {fake_sk} {fake_bearer} {fake_tk} {fake_mdcg}");
    store
        .record_negative_result(&NewNegativeResult {
            run_id: Some("run_a"),
            logical_task_id: Some("lt-2"),
            repo_baseline: "deadbeef1234",
            patch_sha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            failure_stage: "verify",
            failure_class: "capability",
            failure_signature: &neg_summary,
            summary: &neg_summary,
            slot_id: Some("slot-b"),
            created_at_ms: 3_400,
        })
        .unwrap();

    store.checkpoint_wal().unwrap();
    drop(store);

    let db_hash_before = sha256_hex(&fs::read(&db).unwrap());

    // 1. Whole-DB trace bundle
    let out = Command::new(axon_bin())
        .args([
            "inspect",
            "--db",
            db.to_str().unwrap(),
            "--trace-bundle",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let val: Value = serde_json::from_slice(&out.stdout).expect("single valid JSON object");
    assert!(val.is_object());
    assert_eq!(val["ok"], true);
    assert_eq!(val["readOnly"], true);
    assert_eq!(val["hasPoolTables"], true);
    assert_eq!(val["hasNegativeResultsTable"], true);

    let pg = &val["proxyGap"];
    assert_eq!(pg["totalDispatches"], 4);
    assert_eq!(pg["generationOkCount"], 4);
    assert_eq!(pg["verifiedOkCount"], 1);
    assert_eq!(pg["verifyFailedCount"], 1);
    assert_eq!(pg["rewardTamperCount"], 1);
    assert_eq!(pg["rollbackFailedCount"], 0);
    assert_eq!(pg["unverifiedCount"], 1);
    assert_eq!(pg["proxyGapBps"], 6666);
    assert_eq!(pg["alertTriggered"], true);
    assert!(pg["alertReason"].is_string());

    let tc = &val["tokenAndCache"];
    assert_eq!(tc["dispatchesWithPrefixHash"], 2);
    assert_eq!(tc["uniquePrefixHashes"], 1);
    assert_eq!(tc["prefixHashReuseCount"], 1);
    assert_eq!(tc["prefixHashReuseRateBps"], 5000);
    assert_eq!(tc["uncachedPromptTokens"], 40);
    assert_eq!(tc["cachedPromptTokens"], 60);
    assert_eq!(tc["completionTokens"], 30);
    assert_eq!(tc["knownCacheSplitRows"], 1);
    assert_eq!(tc["unknownCacheSplitRows"], 3);

    let writer = &val["profiles"]["writer_js"];
    assert_eq!(writer["dispatchCount"], 3);
    assert_eq!(writer["stageTimings"]["queueWait"]["p50Ms"], 20);
    assert_eq!(writer["stageTimings"]["queueWait"]["p95Ms"], 30);
    assert_eq!(writer["stageTimings"]["worktree"]["p50Ms"], 40);
    assert_eq!(writer["stageTimings"]["worktree"]["p95Ms"], 60);
    assert_eq!(writer["stageTimings"]["llmWait"]["p50Ms"], 200);
    assert_eq!(writer["stageTimings"]["llmWait"]["p95Ms"], 300);
    assert_eq!(writer["stageTimings"]["verify"]["p50Ms"], 60);
    assert_eq!(writer["stageTimings"]["verify"]["p95Ms"], 90);
    assert_eq!(writer["stageTimings"]["teardown"]["p50Ms"], 15);
    assert_eq!(writer["stageTimings"]["teardown"]["p95Ms"], 25);
    let writer_costs = writer["logicalTaskCosts"].as_array().unwrap();
    assert_eq!(writer_costs.len(), 2);
    let lt1 = writer_costs
        .iter()
        .find(|c| c["logicalTaskId"] == "lt-1")
        .unwrap();
    assert_eq!(lt1["totalAttempts"], 2);
    assert_eq!(lt1["verifiedOkAttempts"], 1);
    assert_eq!(lt1["verifyFailures"], 1);
    assert_eq!(lt1["deliveredSuccessfully"], true);

    let ro = &val["profiles"]["readonly"];
    assert_eq!(ro["dispatchCount"], 1);
    assert_eq!(ro["stageTimings"]["llmWait"]["p50Ms"], 55);
    assert_eq!(ro["stageTimings"]["llmWait"]["p95Ms"], 55);
    assert_eq!(ro["logicalTaskCosts"].as_array().unwrap().len(), 1);

    let clusters = val["failureClusters"].as_array().unwrap();
    assert_eq!(clusters.len(), 2);
    assert!(clusters.iter().any(|c| {
        c["failureClass"] == "reward_tamper"
            && c["count"] == 1
            && c["sampleSlots"] == serde_json::json!(["slot-b"])
    }));
    assert!(clusters.iter().any(|c| {
        c["failureClass"] == "capability"
            && c["failureSignature"] == "assert_eq failed"
            && c["count"] == 1
            && c["sampleSlots"] == serde_json::json!(["slot-a"])
    }));

    let neg = &val["negativeResults"];
    assert_eq!(neg["totalCount"], 1);
    assert_eq!(neg["byStage"]["verify"], 1);
    assert_eq!(neg["byClass"]["capability"], 1);
    assert_eq!(neg["recent"][0]["patchSha256Short"], "0123456789ab");

    let forbidden = [
        fake_sk.as_str(),
        "projLeakTest123456",
        "BEARERLEAK999",
        fake_tk.as_str(),
        "internal987654",
        fake_mdcg.as_str(),
        "tok987654",
    ];
    assert_no_secret_in_json(&val, &forbidden);

    // 2. Filtered trace bundle for run_b (unknown tokens & unverified gap MUST be null!)
    let out_b = Command::new(axon_bin())
        .args([
            "inspect",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            "run_b",
            "--trace-bundle",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out_b.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out_b.stderr)
    );
    let val_b: Value = serde_json::from_slice(&out_b.stdout).expect("single valid JSON object");
    assert_eq!(val_b["ok"], true);
    assert_eq!(val_b["readOnly"], true);
    assert_eq!(val_b["runIdFilter"], "run_b");
    assert!(val_b["tokenAndCache"]["uncachedPromptTokens"].is_null());
    assert!(val_b["tokenAndCache"]["cachedPromptTokens"].is_null());
    assert!(val_b["tokenAndCache"]["completionTokens"].is_null());
    assert_eq!(val_b["tokenAndCache"]["knownCacheSplitRows"], 0);
    assert_eq!(val_b["tokenAndCache"]["unknownCacheSplitRows"], 1);
    assert!(val_b["proxyGap"]["proxyGapBps"].is_null());
    assert_eq!(val_b["proxyGap"]["alertTriggered"], false);
    assert!(val_b["proxyGap"]["alertReason"].is_null());
    assert_eq!(val_b["negativeResults"]["totalCount"], 0);
    assert_no_secret_in_json(&val_b, &forbidden);

    let db_hash_after = sha256_hex(&fs::read(&db).unwrap());
    assert_eq!(
        db_hash_before, db_hash_after,
        "trace-bundle must NEVER modify DB bytes"
    );
}

#[test]
fn trace_bundle_handles_legacy_v010_db_readonly_without_modifying_bytes() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("legacy_v010.db");

    let store = SqliteStore::open(&db).unwrap();
    store
        .execute_raw_sql_for_test(
            "DROP TABLE worker_leases;
             DROP TABLE task_queue;
             DROP TABLE dispatch_log;
             DROP TABLE slot_health;
             DROP TABLE negative_results;",
        )
        .unwrap();
    store.checkpoint_wal().unwrap();
    drop(store);

    let db_hash_before = sha256_hex(&fs::read(&db).unwrap());

    let out = Command::new(axon_bin())
        .args([
            "inspect",
            "--db",
            db.to_str().unwrap(),
            "--trace-bundle",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let val: Value = serde_json::from_slice(&out.stdout).expect("single valid JSON object");
    assert!(val.is_object());
    assert_eq!(val["ok"], true);
    assert_eq!(val["readOnly"], true);
    assert_eq!(val["hasPoolTables"], false);
    assert_eq!(val["hasNegativeResultsTable"], false);
    assert!(val["tokenAndCache"]["uncachedPromptTokens"].is_null());
    assert!(val["tokenAndCache"]["cachedPromptTokens"].is_null());
    assert!(val["tokenAndCache"]["completionTokens"].is_null());
    assert!(val["proxyGap"]["proxyGapBps"].is_null());
    assert_eq!(val["proxyGap"]["alertTriggered"], false);
    assert_eq!(val["negativeResults"]["totalCount"], 0);

    let db_hash_after = sha256_hex(&fs::read(&db).unwrap());
    assert_eq!(
        db_hash_before, db_hash_after,
        "trace-bundle must NEVER modify legacy DB bytes"
    );
}
