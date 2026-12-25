use super::*;
use serde_json::json;

fn readonly(id: &str, depends_on: &[&str]) -> Value {
    json!({"taskId":id,"prompt":format!("do {id}"),"dependsOn":depends_on})
}

#[test]
fn loop_approves_on_lap_one_and_propagates_models() {
    let root = tempfile::tempdir().unwrap();
    let req = parse_request(json!({
        "mode": "loop",
        "goal": "Summarize module responsibilities",
        "acceptanceCriteria": ["Cite exact functions"],
        "workerModel": "gemini-4-helium-low",
        "reviewerModel": "gemini-4-neon-medium",
        "maxLaps": 3
    }))
    .unwrap();
    let PhaseRequest::Loop(loop_req) = req else {
        panic!("expected loop request");
    };
    let mut seen = Vec::new();
    let report = run_loop_with_mode(root.path(), false, false, &loop_req, |task, lap, _| {
        seen.push((lap, task.task_id.clone(), task.model.clone(), task.role));
        if task.task_id.starts_with("loop_worker_") {
            Ok(json!({"status":"completed","output":"Module handles parsing and validation."}))
        } else {
            Ok(json!({
                "status":"completed",
                "output": r#"{"verdict":"APPROVE","summary":"Looks complete","issues":[]}"#
            }))
        }
    })
    .unwrap();
    assert_eq!(report.status, "completed");
    assert_eq!(report.stop_reason, "reviewer_approved");
    assert!(!report.verified);
    assert_eq!(report.laps_completed, 1);
    assert_eq!(seen.len(), 2);
    assert_eq!(
        seen[0],
        (
            1,
            "loop_worker_1".into(),
            Some("gemini-4-helium-low".into()),
            Role::Readonly
        )
    );
    assert_eq!(
        seen[1],
        (
            1,
            "loop_reviewer_1".into(),
            Some("gemini-4-neon-medium".into()),
            Role::Readonly
        )
    );
}

#[test]
fn loop_l0_failure_skips_reviewer_then_recovers_on_lap_two() {
    let root = tempfile::tempdir().unwrap();
    let wt = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("lib.rs"), "pub fn f() {}\n").unwrap();
    let req = parse_request(json!({
        "mode": "loop",
        "goal": "Fix lib.rs",
        "acceptanceCriteria": ["Valid Rust syntax"],
        "role": "writer",
        "ownedFiles": ["lib.rs"],
        "maxLaps": 2
    }))
    .unwrap();
    let PhaseRequest::Loop(loop_req) = req else {
        panic!("expected loop request");
    };
    let mut reviewer_calls = 0usize;
    let report = run_loop_with_mode(root.path(), true, false, &loop_req, |task, lap, prompt| {
        if task.task_id.starts_with("loop_worker_") {
            if lap == 1 {
                // Unbalanced brace triggers deterministic L0 preflight failure.
                std::fs::write(wt.path().join("lib.rs"), "pub fn f() {\n").unwrap();
                Ok(json!({
                    "status": "completed",
                    "output": "attempt 1",
                    "worktree": {
                        "worktreePath": wt.path().to_string_lossy(),
                        "changedFiles": ["lib.rs"]
                    }
                }))
            } else {
                assert!(prompt.contains("L0 gate failed"), "{prompt}");
                std::fs::write(wt.path().join("lib.rs"), "pub fn f() { let _x = 1; }\n").unwrap();
                Ok(json!({
                    "status": "completed",
                    "output": "attempt 2 fixed brace",
                    "worktree": {
                        "worktreePath": wt.path().to_string_lossy(),
                        "changedFiles": ["lib.rs"]
                    }
                }))
            }
        } else {
            reviewer_calls += 1;
            Ok(json!({
                "status": "completed",
                "output": r#"{"verdict":"APPROVE","summary":"Fixed","issues":[]}"#
            }))
        }
    })
    .unwrap();
    assert_eq!(report.status, "completed");
    assert_eq!(report.stop_reason, "reviewer_approved");
    assert_eq!(report.laps_completed, 2);
    assert!(!report.laps[0].l0_passed);
    assert!(!report.laps[0].reviewer_called);
    assert!(report.laps[1].l0_passed);
    assert!(report.laps[1].reviewer_called);
    assert_eq!(reviewer_calls, 1);
}

#[test]
fn loop_revise_then_exhaustion_stall_and_bounds() {
    let root = tempfile::tempdir().unwrap();
    // Invalid maxLaps (0 and 6) rejected.
    assert!(
        parse_request(json!({
            "mode": "loop", "goal": "g", "acceptanceCriteria": ["c"], "maxLaps": 0
        }))
        .is_err()
    );
    assert!(
        parse_request(json!({
            "mode": "loop", "goal": "g", "acceptanceCriteria": ["c"], "maxLaps": 6
        }))
        .is_err()
    );

    // REVISE until max_laps exhausted.
    let PhaseRequest::Loop(req_exhaust) = parse_request(json!({
        "mode": "loop", "goal": "g", "acceptanceCriteria": ["c"], "maxLaps": 2
    }))
    .unwrap() else {
        panic!("expected loop")
    };
    let rep = run_loop_with_mode(root.path(), false, false, &req_exhaust, |task, lap, _| {
        if task.task_id.starts_with("loop_worker_") {
            Ok(json!({"status":"completed","output":format!("draft {lap}")}))
        } else {
            Ok(json!({"status":"completed","output":r#"{"verdict":"REVISE","summary":"needs work","issues":["missing test"]}"#}))
        }
    })
    .unwrap();
    assert_eq!(rep.status, "failed");
    assert_eq!(rep.stop_reason, "max_laps_exhausted");
    assert_eq!(rep.laps_completed, 2);

    // Identical repeated output stalls early without calling reviewer on lap 2.
    let mut rev_calls = 0usize;
    let rep_stall =
        run_loop_with_mode(root.path(), false, false, &req_exhaust, |task, _, _| {
            if task.task_id.starts_with("loop_worker_") {
                Ok(json!({"status":"completed","output":"exact same output"}))
            } else {
                rev_calls += 1;
                Ok(json!({"status":"completed","output":r#"{"verdict":"REVISE","summary":"try again","issues":["more detail"]}"#}))
            }
        })
        .unwrap();
    assert_eq!(rep_stall.status, "failed");
    assert_eq!(rep_stall.stop_reason, "no_progress_stalled");
    assert_eq!(rev_calls, 1);

    // Malformed reviewer reply fails honestly (never fakes approval).
    let rep_bad = run_loop_with_mode(root.path(), false, false, &req_exhaust, |task, _, _| {
        if task.task_id.starts_with("loop_worker_") {
            Ok(json!({"status":"completed","output":"ok draft"}))
        } else {
            Ok(json!({"status":"completed","output":"Looks great!"}))
        }
    })
    .unwrap();
    assert_eq!(rep_bad.status, "failed");
    assert_eq!(rep_bad.stop_reason, "reviewer_invalid_verdict");
}

#[test]
fn max_total_tokens_trips_breaker_and_stops_unstarted_tasks() {
    let root = tempfile::tempdir().unwrap();
    let raw = json!({
        "maxTotalTokens": 100,
        "stopConditions": ["stop on token limit"],
        "tasks": [
            readonly("first", &[]),
            readonly("second", &["first"]),
            readonly("third", &[])
        ]
    });
    let mut called = Vec::new();
    let report = run_phase(root.path(), false, raw, |task, _, _| {
        called.push(task.task_id.clone());
        Ok(json!({
            "status": "completed",
            "output": "done",
            "usage": { "promptTokens": 70, "completionTokens": 45 }
        }))
    })
    .unwrap();
    assert_eq!(called, ["first"]);
    assert_eq!(report.status, "stopped");
    assert_eq!(report.total_tokens_used, 115);
    assert_eq!(report.max_total_tokens, Some(100));
    assert_eq!(
        report.termination_reason,
        Some("budget_token_limit_exceeded")
    );
    assert_eq!(report.stop_conditions, ["stop on token limit"]);
    assert_eq!(report.tasks[0].status, "completed");
    assert_eq!(report.tasks[1].status, "stopped");
    assert_eq!(report.tasks[1].attempts, 0);
    assert_eq!(
        report.tasks[1].error.as_deref(),
        Some("budget_token_limit_exceeded")
    );
    assert_eq!(report.tasks[2].status, "stopped");
    assert_eq!(report.tasks[2].attempts, 0);
}

#[test]
fn review_distinct_from_enforces_hints_and_flags_degraded_without_pretending_independent() {
    let root = tempfile::tempdir().unwrap();
    // 1. Same model / slot -> independent_review_degraded = true
    let raw_same = json!({
        "tasks": [
            readonly("impl", &[]),
            {
                "taskId": "rev",
                "prompt": "review impl",
                "dependsOn": ["impl"],
                "reviewDistinctFrom": ["impl"]
            }
        ]
    });
    let mut saw_hints = DispatchHints::default();
    let rep_same =
        run_phase_with_hints(root.path(), false, false, raw_same, |task, _, _, hints| {
            if task.task_id == "rev" {
                saw_hints = hints.clone();
            }
            Ok(json!({
                "status": "completed",
                "slotId": "slot-a",
                "model": "gpt-5",
                "output": "ok"
            }))
        })
        .unwrap();
    assert_eq!(saw_hints.exclude_slots, ["slot-a"]);
    assert_eq!(saw_hints.exclude_models, ["gpt-5"]);
    assert!(rep_same.independent_review_degraded);
    assert!(rep_same.tasks[1].independent_review_degraded);
    assert!(rep_same.tasks[1].independent_review_note.is_some());

    // 2. Different slot and model but SAME family when requireDistinctFamily=true -> degraded
    let raw_same_fam = json!({
        "tasks": [
            readonly("impl", &[]),
            {
                "taskId": "rev",
                "prompt": "review impl",
                "reviewDistinctFrom": ["impl"],
                "requireDistinctFamily": true
            }
        ]
    });
    let rep_same_fam = run_phase_with_hints(
        root.path(),
        false,
        false,
        raw_same_fam,
        |task, _, _, hints| {
            if task.task_id == "impl" {
                Ok(json!({"status":"completed","slotId":"s1","model":"gpt-5-mini","output":"ok"}))
            } else {
                assert_eq!(hints.exclude_families, ["openai"]);
                Ok(json!({"status":"completed","slotId":"s2","model":"gpt-5","output":"ok"}))
            }
        },
    )
    .unwrap();
    assert!(rep_same_fam.independent_review_degraded);
    assert!(rep_same_fam.tasks[1].independent_review_degraded);

    // 3. Truly heterogeneous slot + model + family -> NOT degraded
    let raw_diff = json!({
        "tasks": [
            readonly("impl", &[]),
            {
                "taskId": "rev",
                "prompt": "review impl",
                "reviewDistinctFrom": ["impl"],
                "requireDistinctFamily": true
            }
        ]
    });
    let rep_diff = run_phase_with_hints(root.path(), false, false, raw_diff, |task, _, _, _| {
        if task.task_id == "impl" {
            Ok(json!({"status":"completed","slotId":"s1","model":"gpt-5","output":"ok"}))
        } else {
            Ok(json!({"status":"completed","slotId":"s2","model":"claude-sonnet-4","output":"ok"}))
        }
    })
    .unwrap();
    assert!(!rep_diff.independent_review_degraded);
    assert!(!rep_diff.tasks[1].independent_review_degraded);
}

#[test]
fn compact_receipt_appends_only_to_mutable_suffix_and_preserves_prefix_hash() {
    let mut files = std::collections::BTreeMap::new();
    files.insert("src/lib.rs".into(), "pub fn a() -> u8 { 1 }\n".into());
    let packed = axon_context::PackedContext {
        mode: axon_context::ContextMode::TargetOnly,
        files,
        input_bytes: 23,
        selected_symbols: vec!["a".into()],
        fallback_triggered: false,
        fallback_reason: None,
    };
    let base = axon_context::assemble_frozen_prompt("SYSTEM RULES", &packed, "Inspect a()");
    let compact = apply_compact_receipt_to_assembly(&base, true);
    assert_eq!(compact.frozen_prefix, base.frozen_prefix);
    assert_eq!(compact.prefix_hash, base.prefix_hash);
    assert_eq!(compact.prefix_bytes, base.prefix_bytes);
    assert!(compact.mutable_suffix.starts_with(&base.mutable_suffix));
    assert!(
        compact
            .mutable_suffix
            .contains("Disproved hypotheses / gaps")
    );
    assert!(compact.suffix_bytes > base.suffix_bytes);

    let root = tempfile::tempdir().unwrap();
    let raw = json!({
        "tasks": [{
            "taskId": "c1",
            "prompt": "Check module",
            "compactReceipt": true
        }]
    });
    let report = run_phase(root.path(), false, raw, |_, _, prompt| {
        assert!(prompt.contains("compact receipt"));
        Ok(json!({"status":"completed","output":"- Conclusion: ok"}))
    })
    .unwrap();
    assert_eq!(
        report.tasks[0].compact_receipt_char_budget,
        Some(COMPACT_RECEIPT_CHAR_BUDGET)
    );
    assert_eq!(report.tasks[0].compact_receipt_within_budget, Some(true));
    assert_eq!(
        report.tasks[0].receipt.as_ref().unwrap()["compactReceiptCharBudget"],
        COMPACT_RECEIPT_CHAR_BUDGET
    );
}
