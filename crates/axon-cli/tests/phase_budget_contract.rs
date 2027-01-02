//! Standalone contract tests for phase budget control and overrun prevention.

#[path = "../src/harness/phase_budget.rs"]
mod phase_budget;

use phase_budget::{
    BudgetEnforcementCapability, BudgetStage, PhaseBudgetLedger, ReserveRequest, UsageSample,
    usage_sample_from_value,
};
use serde_json::json;

#[test]
fn snapshot_serializes_expected_camel_case_contract_fields() {
    let ledger = PhaseBudgetLedger::new(
        Some(10_000),
        false,
        BudgetEnforcementCapability::external_pool(true, true),
    );
    let res = ledger
        .try_reserve(ReserveRequest {
            call_id: "contract-1".to_string(),
            stage: BudgetStage::Execute,
            estimated_input_tokens: 1_000,
            desired_output_cap: Some(2_000),
            min_output_tokens: 1,
            explicit_reserve: None,
        })
        .expect("reserve should succeed");
    assert_eq!(res.max_output_tokens, 2_000);

    let sample = usage_sample_from_value(&json!({
        "usage": {
            "promptTokens": 1000,
            "cachedPromptTokens": 600,
            "completionTokens": 400,
            "totalTokens": 1400,
            "usageKnown": true
        }
    }));
    let settled = ledger.settle("contract-1", BudgetStage::Execute, sample);
    assert_eq!(settled.charged_tokens, 1_400);

    let snap_json = serde_json::to_value(&settled.snapshot).expect("snapshot must serialize");
    for key in [
        "maxTotalTokens",
        "knownSpentFloor",
        "usageComplete",
        "overrunTokens",
        "reservedTokens",
        "remainingAvailable",
        "stopReason",
        "requireHardTokenCap",
        "capability",
        "events",
    ] {
        assert!(
            snap_json.get(key).is_some(),
            "missing expected snapshot field: {key}"
        );
    }
    assert_eq!(snap_json["maxTotalTokens"], 10_000);
    assert_eq!(snap_json["knownSpentFloor"], 1_400);
    assert_eq!(snap_json["usageComplete"], true);
    assert_eq!(snap_json["overrunTokens"], 0);
    assert_eq!(snap_json["remainingAvailable"], 8_600);
    assert_eq!(snap_json["capability"]["totalTokenHardCapGuaranteed"], false);
}

#[test]
fn unlimited_ledger_tracks_spend_without_blocking() {
    let ledger = PhaseBudgetLedger::new(
        None,
        false,
        BudgetEnforcementCapability::checked_lan_ollama(),
    );
    let r = ledger
        .try_reserve(ReserveRequest {
            call_id: "unlim-1".to_string(),
            stage: BudgetStage::Planner,
            estimated_input_tokens: 250,
            desired_output_cap: Some(500),
            min_output_tokens: 1,
            explicit_reserve: None,
        })
        .expect("unlimited ledger should admit");
    assert_eq!(r.remaining_after_reserve, None);
    let s = ledger.settle(
        "unlim-1",
        BudgetStage::Planner,
        UsageSample {
            total_tokens: Some(400),
            usage_known: true,
            ..Default::default()
        },
    );
    assert_eq!(s.overrun_tokens, 0);
    assert_eq!(s.snapshot.known_spent_floor, 400);
    assert_eq!(s.snapshot.remaining_available, None);
}
