//! Tests for strategy comparison, retry/budget caps, duplicate-dispatch rejection,
//! unknown-model preservation, and unknown-cost coverage accounting.

use std::collections::BTreeMap;

use axon_router::{
    DispatchGuard, RouterError, RouterPolicy, RoutingStrategy, TaskOutcome, builtin_default_policy,
    builtin_offline_trace, compare_strategies, evaluate_strategy,
};

#[test]
fn compares_single_model_vs_low_cost_escalate_with_honest_unknowns() {
    let dataset = builtin_offline_trace();
    let policy = builtin_default_policy();
    let baseline = RoutingStrategy::SingleModel {
        model: "strong".into(),
    };
    let candidate = RoutingStrategy::LowCostEscalate {
        tiers: vec!["cheap".into(), "strong".into()],
    };

    let report = compare_strategies(&dataset, &baseline, &candidate, &policy).unwrap();
    assert!(report.is_mock_offline_trace);
    assert_eq!(report.data_origin, "offline_mock_trace");

    // Baseline skips missing strong entry cleanly as unknown (7 evaluated, 1 unknown).
    assert_eq!(report.baseline.total_tasks, 8);
    assert_eq!(report.baseline.evaluated_tasks, 7);
    assert_eq!(report.baseline.unknown_outcome_tasks, 1);
    assert_eq!(report.baseline.first_pass_count, 6);
    assert_eq!(report.baseline.final_delivered_count, 6);
    assert_eq!(report.baseline.human_intervention_count, 1);
    assert!(report.baseline.latency_p50_ms.is_some());
    assert!(report.baseline.latency_p95_ms.is_some());

    // Candidate delivers 3 on cheap first-pass, 3 after escalate, 1 human intervention, 1 unknown missing strong.
    assert_eq!(report.candidate.total_tasks, 8);
    assert_eq!(report.candidate.evaluated_tasks, 7);
    assert_eq!(report.candidate.unknown_outcome_tasks, 1);
    assert_eq!(report.candidate.first_pass_count, 3);
    assert_eq!(report.candidate.final_delivered_count, 6);
    assert_eq!(report.candidate.human_intervention_count, 1);
    assert!(report.candidate.total_retries > 0);
    // One attempt had unknown cost (`None`) -> cost coverage strictly < 100%!
    assert_eq!(report.candidate.unknown_cost_attempts, 2); // mock-unknown-cost cheap + mock-missing-strong strong
    assert!(report.candidate.cost_coverage_pct < 100.0);
    assert!(report.candidate.known_cost_total < report.baseline.known_cost_total);

    // Ensure missing model stayed strictly UnknownMissingModel.
    assert!(report.candidate.tasks.iter().any(|t| matches!(
        &t.outcome,
        TaskOutcome::UnknownMissingModel { missing_model } if missing_model == "strong"
    )));
}

#[test]
fn budget_cap_and_max_retries_stop_dispatch_cleanly() {
    let dataset = builtin_offline_trace();
    let tight_budget = RouterPolicy {
        max_retries: 1,
        budget_unit: "demo_logical_units".into(),
        budget_limit: 20, // enough for cheap (reserve 6), NOT enough for strong (reserve 25)
        per_model_reserve: BTreeMap::from([("cheap".into(), 6), ("strong".into(), 25)]),
    };
    let summary = evaluate_strategy(
        &dataset,
        &RoutingStrategy::LowCostEscalate {
            tiers: vec!["cheap".into(), "strong".into()],
        },
        &tight_budget,
    )
    .unwrap();
    assert_eq!(summary.final_delivered_count, 3);
    assert!(
        summary
            .tasks
            .iter()
            .any(|t| matches!(t.outcome, TaskOutcome::HumanInterventionBudgetExhausted))
    );

    // max_retries = 0 prevents escalating after cheap fails.
    let no_retry = RouterPolicy {
        max_retries: 0,
        budget_unit: "demo_logical_units".into(),
        budget_limit: 100,
        per_model_reserve: BTreeMap::from([("cheap".into(), 6), ("strong".into(), 25)]),
    };
    let summary = evaluate_strategy(
        &dataset,
        &RoutingStrategy::LowCostEscalate {
            tiers: vec!["cheap".into(), "strong".into()],
        },
        &no_retry,
    )
    .unwrap();
    assert_eq!(summary.total_retries, 0);
    assert_eq!(summary.final_delivered_count, 3);
    assert_eq!(summary.human_intervention_count, 5);
}

#[test]
fn dispatch_guard_rejects_duplicate_dispatch() {
    let mut g = DispatchGuard::default();
    g.try_register("t1", "cheap#1").unwrap();
    let err = g.try_register("t1", "cheap#1").unwrap_err();
    assert_eq!(
        err,
        RouterError::DuplicateDispatch {
            task_id: "t1".into(),
            dispatch_key: "cheap#1".into(),
        }
    );
    assert_eq!(g.rejected_count(), 1);
    g.try_register("t1", "strong#2").unwrap();
}
