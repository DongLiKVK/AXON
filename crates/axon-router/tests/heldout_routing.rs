//! Deterministic, synthetic, paired replay. Family labels are supplied before dispatch.
use axon_router::{
    OfflineModelTrace, OfflineTraceDataset, RouterPolicy, RoutingStrategy, StrategySummary,
    TaskOutcome, builtin_default_policy, compare_strategies,
    engine::{CalibratedRouter, FirstChoice},
};
use std::collections::BTreeSet;

type Row = (
    &'static str,
    &'static str,
    Option<OfflineModelTrace>,
    Option<OfflineModelTrace>,
);

fn hit(cost: u64) -> Option<OfflineModelTrace> {
    Some(OfflineModelTrace {
        passed: true,
        latency_ms: 50 + 10 * cost,
        known_cost: Some(cost),
        error: None,
    })
}

fn miss(cost: Option<u64>) -> Option<OfflineModelTrace> {
    Some(OfflineModelTrace {
        passed: false,
        latency_ms: if cost.is_some() { 250 } else { 900 },
        known_cost: cost,
        error: Some(
            if cost.is_some() {
                "rejected"
            } else {
                "timeout"
            }
            .into(),
        ),
    })
}

fn dataset(rows: Vec<Row>) -> (OfflineTraceDataset, Vec<&'static str>) {
    let mut data = OfflineTraceDataset {
        origin: "offline_mock_paired".into(),
        tasks: vec![],
        entries: Default::default(),
    };
    let mut families = Vec::new();
    for (id, family, cheap, strong) in rows {
        data.tasks.push(id.into());
        families.push(family);
        let entries = [("cheap", cheap), ("strong", strong)]
            .into_iter()
            .filter_map(|(model, obs)| Some((model.to_owned(), obs?)))
            .collect();
        assert!(data.entries.insert(id.into(), entries).is_none());
    }
    (data, families)
}

fn training() -> (OfflineTraceDataset, Vec<&'static str>) {
    dataset(vec![
        ("c1", "repair", miss(Some(5)), hit(18)),
        ("c2", "repair", miss(Some(2)), hit(19)),
        ("c3", "repair", hit(4), miss(Some(17))),
        ("c4", "edit", hit(2), miss(Some(18))),
        ("c5", "edit", hit(3), hit(20)),
        ("c6", "query", hit(3), miss(Some(17))),
        ("c7", "query", miss(Some(3)), hit(21)),
        ("c8", "query", None, hit(20)),
    ])
}

fn frozen() -> CalibratedRouter {
    let (data, families) = training();
    CalibratedRouter::fit(&data, &families, "cheap", "strong").unwrap()
}

fn heldout() -> (OfflineTraceDataset, Vec<&'static str>) {
    dataset(vec![
        ("h01", "edit", hit(2), miss(Some(19))),
        ("h02", "repair", miss(Some(5)), hit(20)),
        ("h03", "query", miss(Some(3)), hit(21)),
        ("h04", "repair", hit(4), miss(Some(18))),
        ("h05", "edit", miss(None), hit(23)),
        ("h06", "query", miss(Some(2)), None),
        ("h07", "edit", None, hit(17)),
        ("h08", "repair", miss(None), hit(24)),
        ("h09", "query", miss(Some(3)), miss(Some(19))),
        ("h10", "edit", hit(3), hit(20)),
        ("h11", "repair", hit(3), None),
        ("h12", "query", hit(4), miss(Some(20))),
        ("h13", "repair", miss(Some(4)), miss(None)),
        ("h14", "translate", miss(Some(2)), hit(17)),
        ("h15", "edit", hit(3), None),
        ("h16", "repair", miss(Some(6)), hit(22)),
    ])
}

fn policy(limit: u64) -> RouterPolicy {
    RouterPolicy {
        budget_limit: limit,
        ..builtin_default_policy()
    }
}

fn audit(report: &StrategySummary, p: &RouterPolicy) {
    let mut seen = BTreeSet::new();
    for task in &report.tasks {
        let mut left = p.budget_limit;
        let mut known = 0;
        let mut unknown = 0;
        assert!(task.attempts.len() <= p.max_retries as usize + 1);
        for a in &task.attempts {
            assert!(seen.insert((&task.task_id, &a.dispatch_key)));
            assert_eq!(a.reserved, p.per_model_reserve[&a.model]);
            assert!(a.reserved <= left, "dispatch exceeds task budget");
            assert!(a.known_cost.unwrap_or(a.reserved) <= left);
            left -= a.known_cost.unwrap_or(a.reserved);
            known += a.known_cost.unwrap_or_default();
            unknown += usize::from(a.known_cost.is_none());
        }
        assert_eq!(
            (task.known_cost_total, task.unknown_cost_attempts),
            (known, unknown)
        );
        assert_eq!(
            matches!(
                task.outcome,
                TaskOutcome::DeliveredFirstPass | TaskOutcome::DeliveredAfterRetry
            ),
            task.attempts.last().is_some_and(|a| a.passed == Some(true))
        );
    }
    assert_eq!(seen.len(), report.total_attempts);
}

#[test]
fn paired_replay() {
    let router = frozen();
    let (data, families) = heldout();
    let (train, _) = training();
    assert!(data.tasks.len() >= 12 && data.tasks.iter().all(|id| !train.entries.contains_key(id)));
    let p = policy(28);
    let pair = compare_strategies(
        &data,
        &RoutingStrategy::SingleModel {
            model: "strong".into(),
        },
        &RoutingStrategy::LowCostEscalate {
            tiers: vec!["cheap".into(), "strong".into()],
        },
        &p,
    )
    .unwrap();
    let chosen = router.evaluate(&data, &families, &p).unwrap();
    for report in [&pair.baseline, &pair.candidate, &chosen] {
        audit(report, &p);
        assert!(
            report
                .tasks
                .iter()
                .map(|t| &t.task_id)
                .eq(data.tasks.iter())
        );
        println!("REPORT {}", serde_json::to_string(report).unwrap());
    }
    println!(
        "CHOICES {}",
        serde_json::to_string(
            &families
                .iter()
                .map(|family| (*family, format!("{:?}", router.first_choice(family, &p))))
                .collect::<Vec<_>>()
        )
        .unwrap()
    );
    assert_eq!(chosen, router.evaluate(&data, &families, &p).unwrap());
    assert_eq!(
        chosen.tasks[3].outcome,
        TaskOutcome::HumanInterventionRetriesExhausted
    );
    assert_eq!(chosen.tasks[2].outcome, TaskOutcome::DeliveredAfterRetry);
    assert_eq!(chosen.tasks[4].unknown_cost_attempts, 1);
    assert_eq!(
        chosen.tasks[4].outcome,
        TaskOutcome::HumanInterventionBudgetExhausted
    );
    assert_eq!(chosen.unknown_outcome_tasks, 3);
}

#[test]
fn unseen_outcome_cannot_change_first_dispatch() {
    let router = frozen();
    let (mut data, families) = dataset(vec![("probe", "query", miss(Some(2)), hit(17))]);
    let run = |d: &OfflineTraceDataset| {
        router
            .evaluate(d, &families, &policy(28))
            .unwrap()
            .tasks
            .remove(0)
    };
    let before = run(&data);
    data.entries
        .get_mut("probe")
        .unwrap()
        .insert("strong".into(), miss(Some(19)).unwrap());
    let after = run(&data);
    assert_eq!(
        before.attempts[0], after.attempts[0],
        "future result changed first dispatch"
    );
    assert_eq!(before.attempts[0].model, "cheap");
    assert_eq!(before.outcome, TaskOutcome::DeliveredAfterRetry);
    assert_eq!(
        after.outcome,
        TaskOutcome::HumanInterventionRetriesExhausted
    );
    data.entries.get_mut("probe").unwrap().remove("strong");
    let missing = run(&data);
    assert_eq!(before.attempts[0], missing.attempts[0]);
    assert_eq!(missing.attempts[1].passed, None);
    assert!(matches!(
        missing.outcome,
        TaskOutcome::UnknownMissingModel { .. }
    ));
    data.entries.clear();
    assert_eq!(run(&data).attempts.len(), 1);
    assert_eq!(run(&data).attempts[0].passed, None);
}

#[test]
fn task_budget_is_local_and_unknown_cost_holds_reserve() {
    let router = frozen();
    let (data, families) = dataset(vec![
        ("spare", "edit", hit(2), hit(20)),
        ("timeout", "edit", miss(None), hit(18)),
    ]);
    for limit in [0, 5, 6, 24, 25, 30, 31] {
        let p = policy(limit);
        let r = router.evaluate(&data, &families, &p).unwrap();
        audit(&r, &p);
        assert_eq!(
            r.tasks[1].attempts.len(),
            usize::from(limit >= 6) + usize::from(limit >= 31)
        );
        assert_eq!(
            r.tasks[1].known_cost_total,
            if limit >= 31 { 18 } else { 0 }
        );
        assert_eq!(r.tasks[1].unknown_cost_attempts, usize::from(limit >= 6));
    }
    let mut p = policy(100);
    p.max_retries = 0;
    assert_eq!(
        router.evaluate(&data, &families, &p).unwrap().total_retries,
        0
    );
    p.per_model_reserve.remove("strong");
    assert!(router.evaluate(&data, &families, &p).is_err());
}

#[test]
fn calibration_uses_paired_observations_and_visible_metadata() {
    let router = frozen();
    let p = policy(28);
    assert_eq!(
        router.first_choice("repair", &p),
        FirstChoice::StrongAdvantage
    );
    assert_eq!(
        router.first_choice("repair", &policy(24)),
        FirstChoice::StrongOverBudget
    );
    assert_eq!(
        router.first_choice("edit", &p),
        FirstChoice::CheapCompetitive
    );
    assert_eq!(
        router.first_choice("query", &p),
        FirstChoice::CheapCompetitive
    );
    assert_eq!(
        router.first_choice("translate", &p),
        FirstChoice::UnseenFamily
    );
    let (mut data, mut families) = heldout();
    assert!(router.evaluate(&data, &[], &p).is_err());
    let mut expected = router.evaluate(&data, &families, &p).unwrap();
    data.tasks.reverse();
    families.reverse();
    expected.tasks.reverse();
    assert_eq!(expected, router.evaluate(&data, &families, &p).unwrap());
    let (mut train, mut labels) = training();
    train.tasks.push("c3".into());
    labels.push("repair");
    assert!(CalibratedRouter::fit(&train, &labels, "cheap", "strong").is_err());
    let (mut duplicated, _) = dataset(vec![("dup", "edit", hit(3), hit(20))]);
    duplicated.tasks.push("dup".into());
    assert!(
        router
            .evaluate(&duplicated, &["edit", "repair"], &p)
            .is_err()
    );
    assert!(router.evaluate(&duplicated, &["edit", "edit"], &p).is_err());
}
