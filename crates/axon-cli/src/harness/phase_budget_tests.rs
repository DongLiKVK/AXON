use super::*;
use std::sync::Barrier;
use std::thread;

fn req(
    call_id: &str,
    stage: BudgetStage,
    estimated_input_tokens: u64,
    desired_output_cap: Option<u64>,
    min_output_tokens: u64,
    explicit_reserve: Option<u64>,
) -> ReserveRequest {
    ReserveRequest {
        call_id: call_id.to_string(),
        stage,
        estimated_input_tokens,
        desired_output_cap,
        min_output_tokens,
        explicit_reserve,
    }
}

fn known_total(total: u64) -> UsageSample {
    UsageSample {
        prompt_tokens: None,
        cached_prompt_tokens: None,
        completion_tokens: None,
        total_tokens: Some(total),
        usage_known: true,
        partial_known_floor: None,
        field_conflict: false,
    }
}

#[test]
fn canonical_numeric_scenario_and_overrun_preservation() {
    let ledger = PhaseBudgetLedger::new(
        Some(10_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );

    let planner_res = ledger
        .try_reserve(req(
            "planner-1",
            BudgetStage::Planner,
            500,
            Some(1_000),
            1,
            None,
        ))
        .expect("planner reserve should succeed");
    assert_eq!(planner_res.reserved_tokens, 1_500);
    let planner_settle = ledger.settle("planner-1", BudgetStage::Planner, known_total(1_100));
    assert_eq!(planner_settle.charged_tokens, 1_100);
    assert_eq!(ledger.remaining_available(), Some(8_900));

    let next_preview = ledger
        .try_reserve(req(
            "exec-preview",
            BudgetStage::Execute,
            2_000,
            None,
            1,
            None,
        ))
        .expect("preview reserve should succeed");
    assert_eq!(next_preview.max_output_tokens, 6_900);
    ledger.abort_reservation("exec-preview", false);
    assert_eq!(ledger.remaining_available(), Some(8_900));

    let held = ledger
        .try_reserve(req(
            "concurrent-r",
            BudgetStage::Execute,
            100,
            None,
            1,
            Some(1_500),
        ))
        .expect("concurrent reserve should succeed");
    assert_eq!(held.reserved_tokens, 1_500);
    assert_eq!(ledger.remaining_available(), Some(7_400));

    let constrained = ledger
        .try_reserve(req("exec-2", BudgetStage::Execute, 2_000, None, 1, None))
        .expect("constrained reserve should succeed");
    assert_eq!(constrained.max_output_tokens, 5_400);

    let overrun = ledger.settle("exec-2", BudgetStage::Execute, known_total(9_200));
    assert_eq!(overrun.charged_tokens, 9_200);
    assert_eq!(overrun.overrun_tokens, 300);
    assert_eq!(overrun.snapshot.known_spent_floor, 10_300);
    assert_eq!(overrun.snapshot.remaining_available, Some(0));
    assert_eq!(
        overrun.snapshot.stop_reason.as_deref(),
        Some("budget_token_limit_exceeded")
    );

    ledger.abort_reservation("concurrent-r", false);
    let blocked = ledger
        .try_reserve(req("exec-3", BudgetStage::Execute, 10, Some(10), 1, None))
        .expect_err("call after overrun must be blocked");
    assert_eq!(blocked.reason_code, "budget_token_limit_exceeded");
    assert_eq!(blocked.snapshot.known_spent_floor, 10_300);
    assert_eq!(blocked.snapshot.overrun_tokens, 300);
}

#[test]
fn exact_exhaustion_and_over_by_one_block_subsequent_calls() {
    let exact = PhaseBudgetLedger::new(
        Some(10_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );
    exact
        .try_reserve(req("c1", BudgetStage::Execute, 1_000, Some(9_000), 1, None))
        .unwrap();
    let s = exact.settle("c1", BudgetStage::Execute, known_total(10_000));
    assert_eq!(s.overrun_tokens, 0);
    assert_eq!(s.snapshot.remaining_available, Some(0));
    assert_eq!(
        s.snapshot.stop_reason.as_deref(),
        Some("budget_token_limit_exceeded")
    );
    let err = exact
        .try_reserve(req("c2", BudgetStage::Execute, 1, Some(1), 1, None))
        .unwrap_err();
    assert_eq!(err.reason_code, "budget_token_limit_exceeded");

    let over_one = PhaseBudgetLedger::new(
        Some(10_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );
    over_one
        .try_reserve(req("c1", BudgetStage::Execute, 1_000, Some(9_000), 1, None))
        .unwrap();
    let s2 = over_one.settle("c1", BudgetStage::Execute, known_total(10_001));
    assert_eq!(s2.overrun_tokens, 1);
    assert_eq!(s2.snapshot.known_spent_floor, 10_001);
    assert_eq!(s2.snapshot.remaining_available, Some(0));
    let err2 = over_one
        .try_reserve(req("c2", BudgetStage::Execute, 1, Some(1), 1, None))
        .unwrap_err();
    assert_eq!(err2.reason_code, "budget_token_limit_exceeded");
}

#[test]
fn concurrent_reservations_never_exceed_cap() {
    let cap = 1_000u64;
    let ledger = PhaseBudgetLedger::new(
        Some(cap),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );
    let workers = 16usize;
    let barrier = std::sync::Arc::new(Barrier::new(workers));
    let mut handles = Vec::with_capacity(workers);

    for i in 0..workers {
        let l = ledger.clone();
        let b = std::sync::Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            l.try_reserve(req(
                &format!("worker-{i}"),
                BudgetStage::Execute,
                50,
                Some(150),
                1,
                Some(200),
            ))
            .ok()
            .map(|res| res.reserved_tokens)
        }));
    }

    let mut admitted_total = 0u64;
    let mut admitted_count = 0usize;
    for handle in handles {
        if let Some(reserved) = handle.join().expect("thread panicked") {
            admitted_total = admitted_total.saturating_add(reserved);
            admitted_count += 1;
        }
    }

    let snap = ledger.snapshot();
    assert_eq!(admitted_count, 5);
    assert_eq!(admitted_total, cap);
    assert_eq!(snap.reserved_tokens, cap);
    assert_eq!(snap.remaining_available, Some(0));
}

#[test]
fn retry_and_review_stages_are_accounted_separately() {
    let ledger = PhaseBudgetLedger::new(
        Some(5_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );

    ledger
        .try_reserve(req(
            "exec-1",
            BudgetStage::Execute,
            500,
            Some(1_000),
            1,
            None,
        ))
        .unwrap();
    ledger.settle("exec-1", BudgetStage::Execute, known_total(1_200));

    ledger
        .try_reserve(req(
            "retry-1",
            BudgetStage::Retry,
            600,
            Some(1_200),
            1,
            None,
        ))
        .unwrap();
    ledger.settle("retry-1", BudgetStage::Retry, known_total(1_500));

    ledger
        .try_reserve(req(
            "review-1",
            BudgetStage::Review,
            400,
            Some(1_000),
            1,
            None,
        ))
        .unwrap();
    let review_out = ledger.settle("review-1", BudgetStage::Review, known_total(900));

    assert_eq!(review_out.stage, BudgetStage::Review);
    assert_eq!(review_out.snapshot.known_spent_floor, 3_600);
    assert_eq!(review_out.snapshot.remaining_available, Some(1_400));
    assert!(
        review_out
            .snapshot
            .events
            .iter()
            .any(|e| e.stage == Some(BudgetStage::Retry))
    );
    assert!(
        review_out
            .snapshot
            .events
            .iter()
            .any(|e| e.stage == Some(BudgetStage::Review))
    );
}

#[test]
fn cached_prompt_tokens_are_never_double_counted() {
    let ledger = PhaseBudgetLedger::new(
        Some(5_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );
    ledger
        .try_reserve(req(
            "cached-1",
            BudgetStage::Execute,
            1_000,
            Some(500),
            1,
            None,
        ))
        .unwrap();
    let outcome = ledger.settle(
        "cached-1",
        BudgetStage::Execute,
        UsageSample {
            prompt_tokens: Some(1_000),
            cached_prompt_tokens: Some(800),
            completion_tokens: Some(200),
            total_tokens: Some(1_200),
            usage_known: true,
            partial_known_floor: None,
            field_conflict: false,
        },
    );
    assert_eq!(outcome.charged_tokens, 1_200);
    assert!(outcome.usage_complete);
    assert_eq!(outcome.snapshot.remaining_available, Some(3_800));
}

#[test]
fn conflicting_total_tokens_preserves_max_floor_and_marks_unknown() {
    let ledger = PhaseBudgetLedger::new(
        Some(5_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );
    ledger
        .try_reserve(req(
            "conflict-1",
            BudgetStage::Execute,
            500,
            Some(500),
            1,
            None,
        ))
        .unwrap();
    let outcome = ledger.settle(
        "conflict-1",
        BudgetStage::Execute,
        UsageSample {
            prompt_tokens: Some(800),
            cached_prompt_tokens: None,
            completion_tokens: Some(500),
            total_tokens: Some(1_100),
            usage_known: true,
            partial_known_floor: None,
            field_conflict: false,
        },
    );
    assert_eq!(outcome.charged_tokens, 1_300);
    assert!(!outcome.usage_complete);
    assert_eq!(
        outcome.snapshot.stop_reason.as_deref(),
        Some("budget_usage_unknown")
    );
    let err = ledger
        .try_reserve(req(
            "after-conflict",
            BudgetStage::Retry,
            10,
            Some(10),
            1,
            None,
        ))
        .unwrap_err();
    assert_eq!(err.reason_code, "budget_usage_unknown");
}

#[test]
fn incomplete_receipt_preserves_partial_floor_and_blocks_next_call() {
    let ledger = PhaseBudgetLedger::new(
        Some(5_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );
    ledger
        .try_reserve(req(
            "partial-1",
            BudgetStage::Execute,
            100,
            Some(200),
            1,
            None,
        ))
        .unwrap();
    let outcome = ledger.settle(
        "partial-1",
        BudgetStage::Execute,
        UsageSample {
            prompt_tokens: None,
            cached_prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            usage_known: false,
            partial_known_floor: Some(42),
            field_conflict: false,
        },
    );
    assert_eq!(outcome.charged_tokens, 42);
    assert!(!outcome.usage_complete);
    assert_eq!(outcome.snapshot.known_spent_floor, 42);
    assert_eq!(
        outcome.snapshot.stop_reason.as_deref(),
        Some("budget_usage_unknown")
    );
    let err = ledger
        .try_reserve(req("partial-2", BudgetStage::Retry, 10, Some(10), 1, None))
        .unwrap_err();
    assert_eq!(err.reason_code, "budget_usage_unknown");
}

#[test]
fn duplicate_settlement_is_idempotent_without_double_charge() {
    let ledger = PhaseBudgetLedger::new(
        Some(5_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );
    ledger
        .try_reserve(req("dup-1", BudgetStage::Execute, 200, Some(300), 1, None))
        .unwrap();
    let first = ledger.settle("dup-1", BudgetStage::Execute, known_total(450));
    let second = ledger.settle("dup-1", BudgetStage::Execute, known_total(450));
    assert!(!first.already_settled);
    assert!(second.already_settled);
    assert_eq!(second.charged_tokens, 0);
    assert_eq!(second.snapshot.known_spent_floor, 450);

    let dup_res = ledger
        .try_reserve(req("dup-1", BudgetStage::Retry, 10, Some(10), 1, None))
        .unwrap_err();
    assert_eq!(dup_res.reason_code, "budget_duplicate_call_id");
}

#[test]
fn mid_flight_abort_distinguishes_unsent_from_sent() {
    let ledger = PhaseBudgetLedger::new(
        Some(2_000),
        false,
        BudgetEnforcementCapability::native_openai_loopback(),
    );

    ledger
        .try_reserve(req(
            "unsent-1",
            BudgetStage::Execute,
            400,
            Some(600),
            1,
            None,
        ))
        .unwrap();
    assert_eq!(ledger.remaining_available(), Some(1_000));
    let snap_unsent = ledger.abort_reservation("unsent-1", false);
    assert!(snap_unsent.usage_complete);
    assert_eq!(snap_unsent.remaining_available, Some(2_000));
    assert_eq!(snap_unsent.stop_reason, None);

    ledger
        .try_reserve(req("sent-1", BudgetStage::Execute, 400, Some(600), 1, None))
        .unwrap();
    let snap_sent = ledger.abort_reservation("sent-1", true);
    assert!(!snap_sent.usage_complete);
    assert_eq!(
        snap_sent.stop_reason.as_deref(),
        Some("budget_usage_unknown")
    );
    let err = ledger
        .try_reserve(req(
            "after-abort",
            BudgetStage::Retry,
            10,
            Some(10),
            1,
            None,
        ))
        .unwrap_err();
    assert_eq!(err.reason_code, "budget_usage_unknown");
}

#[test]
fn require_hard_cap_blocks_unless_provider_guarantees_it() {
    for cap in [
        BudgetEnforcementCapability::native_openai_loopback(),
        BudgetEnforcementCapability::external_pool(true, true),
        BudgetEnforcementCapability::external_pool(false, false),
        BudgetEnforcementCapability::checked_lan_ollama(),
    ] {
        let ledger = PhaseBudgetLedger::new(Some(10_000), true, cap);
        let err = ledger
            .try_reserve(req("hc-1", BudgetStage::Planner, 100, Some(200), 1, None))
            .unwrap_err();
        assert_eq!(err.reason_code, "budget_hard_cap_unsupported");
    }

    let guaranteed = PhaseBudgetLedger::new(
        Some(10_000),
        true,
        BudgetEnforcementCapability::guaranteed_hard_cap_for_test(),
    );
    let ok = guaranteed
        .try_reserve(req("hc-ok", BudgetStage::Planner, 100, Some(200), 1, None))
        .expect("guaranteed hard-cap provider should allow reservation");
    assert_eq!(ok.reserved_tokens, 300);
}

#[test]
fn estimate_and_usage_value_parser_handle_utf8_and_formats() {
    assert!(PhaseBudgetLedger::estimate_input_tokens("") >= 1);
    assert_eq!(PhaseBudgetLedger::estimate_input_tokens("abcd"), 1);
    assert!(PhaseBudgetLedger::estimate_input_tokens("你好世界") >= 4);

    let camel = serde_json::json!({
        "usage": {
            "promptTokens": 1000,
            "cachedPromptTokens": 800,
            "completionTokens": 200,
            "totalTokens": 1200,
            "usageKnown": true
        }
    });
    let s1 = usage_sample_from_value(&camel);
    assert_eq!(s1.prompt_tokens, Some(1000));
    assert_eq!(s1.cached_prompt_tokens, Some(800));
    assert_eq!(s1.completion_tokens, Some(200));
    assert_eq!(s1.total_tokens, Some(1200));
    assert!(s1.usage_known);

    let snake = serde_json::json!({
        "prompt_tokens": 300,
        "completion_tokens": 50,
        "prompt_tokens_details": { "cached_tokens": 120 }
    });
    let s2 = usage_sample_from_value(&snake);
    assert_eq!(s2.prompt_tokens, Some(300));
    assert_eq!(s2.cached_prompt_tokens, Some(120));
    assert_eq!(s2.completion_tokens, Some(50));
    assert!(s2.usage_known);

    let unknown = serde_json::json!({
        "usage": {
            "usageKnown": false,
            "partialKnownFloor": 77
        }
    });
    let s3 = usage_sample_from_value(&unknown);
    assert!(!s3.usage_known);
    assert_eq!(s3.partial_known_floor, Some(77));
}

#[test]
fn evaluate_usage_sample_catches_cached_partial_and_completeness_conflicts() {
    let eval = |v: serde_json::Value| evaluate_usage_sample(&usage_sample_from_value(&v));

    assert_eq!(
        eval(serde_json::json!({ "prompt_tokens": 87 })),
        (87, false)
    );
    assert_eq!(
        eval(serde_json::json!({ "total_tokens": 0, "prompt_tokens": 87 })),
        (87, false)
    );
    assert_eq!(
        eval(serde_json::json!({
            "total_tokens": 0,
            "prompt_tokens_details": { "cached_tokens": 87 }
        })),
        (87, false)
    );
    assert_eq!(
        eval(serde_json::json!({
            "total_tokens": 25,
            "prompt_tokens_details": { "cached_tokens": 87 }
        })),
        (87, false)
    );
    assert_eq!(
        eval(serde_json::json!({
            "total_tokens": 90,
            "cached_tokens": 87,
            "completion_tokens": 15
        })),
        (102, false)
    );
    assert_eq!(
        eval(serde_json::json!({ "total_tokens": 50, "partial_known_floor": 87 })),
        (87, false)
    );
    assert_eq!(
        eval(serde_json::json!({ "total_tokens": 0, "usageKnown": false })),
        (0, false)
    );
    assert_eq!(
        eval(serde_json::json!({ "total_tokens": 87, "usageComplete": false })),
        (87, false)
    );
    assert_eq!(
        eval(serde_json::json!({
            "prompt_tokens": 90,
            "cached_tokens": 87,
            "completion_tokens": 15,
            "total_tokens": 105
        })),
        (105, true)
    );
    assert_eq!(
        eval(serde_json::json!({
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0
        })),
        (0, true)
    );
    assert_eq!(eval(serde_json::json!({})), (0, false));
}

#[test]
fn strict_multi_alias_and_type_conflicts_are_order_independent_and_idempotent() {
    let eval = |v: serde_json::Value| evaluate_usage_sample(&usage_sample_from_value(&v));

    assert_eq!(
        eval(serde_json::json!({
            "prompt_tokens": 80,
            "completion_tokens": 20,
            "total_tokens": 100,
            "cached_tokens": 75,
            "prompt_tokens_details": { "cached_tokens": 75 },
            "usageKnown": true,
            "usage_known": true
        })),
        (100, true)
    );
    assert_eq!(
        eval(serde_json::json!({
            "prompt_tokens": 80,
            "completion_tokens": 20,
            "total_tokens": 100,
            "prompt_tokens_details": { "cached_tokens": 75 }
        })),
        (100, true)
    );
    assert_eq!(
        eval(serde_json::json!({
            "prompt_tokens": 80,
            "completion_tokens": 20,
            "total_tokens": 100,
            "cachedTokens": 120
        })),
        (140, false)
    );
    let swapped_a = serde_json::json!({
        "promptTokens": 80,
        "completionTokens": 20,
        "totalTokens": 100,
        "cachedTokens": 75,
        "cached_tokens": 120
    });
    let swapped_b = serde_json::json!({
        "promptTokens": 80,
        "completionTokens": 20,
        "totalTokens": 100,
        "cachedTokens": 120,
        "cached_tokens": 75
    });
    assert_eq!(eval(swapped_a.clone()), (140, false));
    assert_eq!(eval(swapped_b.clone()), (140, false));

    let flags_a = serde_json::json!({
        "prompt_tokens": 80,
        "completion_tokens": 20,
        "total_tokens": 100,
        "usageComplete": true,
        "usage_complete": false
    });
    let flags_b = serde_json::json!({
        "prompt_tokens": 80,
        "completion_tokens": 20,
        "total_tokens": 100,
        "usageComplete": false,
        "usage_complete": true
    });
    assert_eq!(eval(flags_a), (100, false));
    assert_eq!(eval(flags_b), (100, false));
}

#[test]
fn strict_type_conflicts_and_sanitizer_idempotency() {
    let eval = |v: serde_json::Value| evaluate_usage_sample(&usage_sample_from_value(&v));
    let swapped_a = serde_json::json!({
        "promptTokens": 80,
        "completionTokens": 20,
        "totalTokens": 100,
        "cachedTokens": 75,
        "cached_tokens": 120
    });
    let swapped_b = serde_json::json!({
        "promptTokens": 80,
        "completionTokens": 20,
        "totalTokens": 100,
        "cachedTokens": 120,
        "cached_tokens": 75
    });

    assert_eq!(
        eval(
            serde_json::json!({ "total_tokens": -5, "prompt_tokens": 80, "completion_tokens": 20 })
        ),
        (100, false)
    );
    assert_eq!(
        eval(
            serde_json::json!({ "total_tokens": "100", "prompt_tokens": 80, "completion_tokens": 20 })
        ),
        (100, false)
    );
    assert_eq!(
        eval(serde_json::json!({
            "prompt_tokens": 80,
            "completion_tokens": 20,
            "total_tokens": 100,
            "prompt_tokens_details": "bad"
        })),
        (100, false)
    );
    assert_eq!(
        eval(serde_json::json!({ "usage": "not-an-object" })),
        (0, false)
    );
    assert!(
        usage_sample_from_value(&serde_json::json!({ "usage": "not-an-object" })).field_conflict
    );

    for raw in [
        swapped_a,
        swapped_b,
        serde_json::json!({
            "prompt_tokens": 90,
            "cached_tokens": 87,
            "completion_tokens": 15,
            "total_tokens": 105,
            "usageComplete": true
        }),
        serde_json::json!({ "usage": 123 }),
    ] {
        let once = sanitize_strict_usage_value(&raw);
        let twice = sanitize_strict_usage_value(&once);
        assert_eq!(once, twice);
    }
    let bad = sanitize_strict_usage_value(&serde_json::json!({
        "promptTokens": 80,
        "completionTokens": 20,
        "totalTokens": 100,
        "cachedTokens": 75,
        "cached_tokens": 120
    }));
    assert_eq!(bad["usageKnown"], false);
    assert_eq!(bad["usageComplete"], false);
    assert_eq!(bad["usageConflict"], true);
    assert_eq!(bad["partialKnownFloor"], 140);
}
