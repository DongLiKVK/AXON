//! Built-in offline synthetic trace dataset (explicitly tagged `offline_mock_trace`).

use std::collections::BTreeMap;

use crate::types::{OfflineModelTrace, OfflineTraceDataset, RouterPolicy};

fn trace(
    passed: bool,
    latency_ms: u64,
    known_cost: Option<u64>,
    error: Option<&str>,
) -> OfflineModelTrace {
    OfflineModelTrace {
        passed,
        latency_ms,
        known_cost,
        error: error.map(ToOwned::to_owned),
    }
}

/// Synthetic offline dataset covering:
/// - L1 tasks passed by cheap tier
/// - L2 tasks failed by cheap tier and recovered by strong tier
/// - Hard task failing both tiers (human intervention)
/// - One task with unknown cost (`None`, never treated as 0)
/// - One task missing the `strong` model observation (strictly preserved as unknown)
pub fn builtin_offline_trace() -> OfflineTraceDataset {
    let mut entries: BTreeMap<String, BTreeMap<String, OfflineModelTrace>> = BTreeMap::new();
    let mut tasks = Vec::new();

    for (id, cheap, strong_opt) in [
        (
            "mock-l1-a",
            trace(true, 180, Some(3), None),
            Some(trace(true, 520, Some(15), None)),
        ),
        (
            "mock-l1-b",
            trace(true, 210, Some(4), None),
            Some(trace(true, 610, Some(18), None)),
        ),
        (
            "mock-l1-c",
            trace(true, 195, Some(3), None),
            Some(trace(true, 490, Some(14), None)),
        ),
        (
            "mock-l2-a",
            trace(false, 220, Some(4), Some("assertion mismatch")),
            Some(trace(true, 640, Some(19), None)),
        ),
        (
            "mock-l2-b",
            trace(false, 240, Some(5), Some("edge case missed")),
            Some(trace(true, 700, Some(21), None)),
        ),
        (
            "mock-l3-hard",
            trace(false, 260, Some(5), Some("incomplete patch")),
            Some(trace(false, 880, Some(25), Some("still failing tests"))),
        ),
        (
            "mock-unknown-cost",
            trace(false, 230, None, Some("upstream omitted usage")),
            Some(trace(true, 590, Some(17), None)),
        ),
        (
            "mock-missing-strong",
            trace(false, 200, Some(4), Some("needs escalation")),
            None,
        ),
    ] {
        tasks.push(id.to_string());
        let mut by_model = BTreeMap::new();
        by_model.insert("cheap".to_string(), cheap);
        if let Some(st) = strong_opt {
            by_model.insert("strong".to_string(), st);
        }
        entries.insert(id.to_string(), by_model);
    }

    OfflineTraceDataset {
        origin: "offline_mock_trace".to_string(),
        tasks,
        entries,
    }
}

pub fn builtin_default_policy() -> RouterPolicy {
    RouterPolicy {
        max_retries: 1,
        budget_unit: "demo_logical_units".to_string(),
        budget_limit: 40,
        per_model_reserve: BTreeMap::from([("cheap".into(), 6), ("strong".into(), 25)]),
    }
}
