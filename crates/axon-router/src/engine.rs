//! Deterministic routing strategy evaluator with duplicate-dispatch, retry, and budget guards.

use std::collections::{BTreeMap, BTreeSet};

use crate::types::{
    AttemptTrace, ComparisonReport, OfflineTraceDataset, RouterError, RouterPolicy,
    RoutingStrategy, StrategySummary, TaskOutcome, TaskResult,
};

/// Prevents duplicate dispatches for the same `(task_id, dispatch_key)` pair.
#[derive(Debug, Default, Clone)]
pub struct DispatchGuard {
    seen: BTreeSet<(String, String)>,
    rejected: usize,
}

impl DispatchGuard {
    pub fn try_register(&mut self, task_id: &str, dispatch_key: &str) -> Result<(), RouterError> {
        let key = (task_id.to_string(), dispatch_key.to_string());
        if !self.seen.insert(key) {
            self.rejected += 1;
            return Err(RouterError::DuplicateDispatch {
                task_id: task_id.to_string(),
                dispatch_key: dispatch_key.to_string(),
            });
        }
        Ok(())
    }

    pub fn rejected_count(&self) -> usize {
        self.rejected
    }
}

/// Why the frozen router starts at a particular tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstChoice {
    StrongAdvantage,
    StrongOverBudget,
    CheapCompetitive,
    UnseenFamily,
}

#[derive(Debug, thiserror::Error)]
pub enum CalibrationError {
    #[error("expected one family per task, in task order")]
    FamilyCount,
    #[error("need two distinct, nonempty model names")]
    InvalidModels,
    #[error("missing reservation for {0}")]
    MissingReserve(String),
    #[error(transparent)]
    Router(#[from] RouterError),
}

/// Frozen family preferences learned from paired first attempts. No task IDs or
/// outcomes are retained. Supply family labels known before dispatch, in task order.
#[derive(Debug)]
pub struct CalibratedRouter {
    tiers: [String; 2],
    prefer_strong: BTreeMap<String, bool>,
}

fn validate_batch(data: &OfflineTraceDataset, families: &[&str]) -> Result<(), CalibrationError> {
    if data.tasks.len() != families.len() {
        return Err(CalibrationError::FamilyCount);
    }
    // A repeated task could otherwise reset its budget, even with different labels.
    let mut guard = DispatchGuard::default();
    for id in &data.tasks {
        guard.try_register(id, "task")?;
    }
    Ok(())
}

impl CalibratedRouter {
    /// Prefer strong only for a strictly higher pass rate on complete pairs.
    /// Ties and families without pairs keep cheap-first escalation.
    pub fn fit(
        data: &OfflineTraceDataset,
        families: &[&str],
        cheap: &str,
        strong: &str,
    ) -> Result<Self, CalibrationError> {
        if cheap.trim().is_empty() || strong.trim().is_empty() || cheap == strong {
            return Err(CalibrationError::InvalidModels);
        }
        validate_batch(data, families)?;
        let mut counts = BTreeMap::<&str, (usize, usize)>::new();
        for (id, &family) in data.tasks.iter().zip(families) {
            if let (Some(low), Some(high)) = (data.lookup(id, cheap), data.lookup(id, strong)) {
                let wins = counts.entry(family).or_default();
                wins.0 += usize::from(low.passed);
                wins.1 += usize::from(high.passed);
            }
        }
        Ok(Self {
            tiers: [cheap.into(), strong.into()],
            prefer_strong: counts
                .into_iter()
                .map(|(family, (low, high))| (family.into(), high > low))
                .collect(),
        })
    }

    /// Only the pre-dispatch family and reservation limit can affect the first tier.
    pub fn first_choice(&self, family: &str, policy: &RouterPolicy) -> FirstChoice {
        match self.prefer_strong.get(family) {
            None => FirstChoice::UnseenFamily,
            Some(false) => FirstChoice::CheapCompetitive,
            Some(true)
                if policy
                    .per_model_reserve
                    .get(&self.tiers[1])
                    .is_some_and(|&r| r <= policy.budget_limit) =>
            {
                FirstChoice::StrongAdvantage
            }
            Some(true) => FirstChoice::StrongOverBudget,
        }
    }

    /// Start at the preferred tier. Only a recorded failure can advance to
    /// the next tier, subject to the same guards as LowCostEscalate.
    pub fn evaluate(
        &self,
        data: &OfflineTraceDataset,
        families: &[&str],
        policy: &RouterPolicy,
    ) -> Result<StrategySummary, CalibrationError> {
        validate_batch(data, families)?;
        for model in &self.tiers {
            if !policy.per_model_reserve.contains_key(model) {
                return Err(CalibrationError::MissingReserve(model.clone()));
            }
        }
        let label = format!("calibrated:{}", self.tiers.join("->"));
        Ok(evaluate_plans(data, policy, label, |index| {
            let first = self.first_choice(families[index], policy);
            let start = usize::from(first == FirstChoice::StrongAdvantage);
            Plan::Tiers(&self.tiers[start..])
        }))
    }
}

#[derive(Clone, Copy)]
enum Plan<'a> {
    Repeat(&'a String),
    Tiers(&'a [String]),
}

/// Evaluate a single routing strategy over `dataset` under `policy`.
pub fn evaluate_strategy(
    dataset: &OfflineTraceDataset,
    strategy: &RoutingStrategy,
    policy: &RouterPolicy,
) -> Result<StrategySummary, RouterError> {
    let plan = match strategy {
        RoutingStrategy::SingleModel { model } => {
            if model.trim().is_empty() {
                return Err(RouterError::EmptyStrategy);
            }
            Plan::Repeat(model)
        }
        RoutingStrategy::LowCostEscalate { tiers } => {
            if tiers.is_empty() || tiers.iter().any(|m| m.trim().is_empty()) {
                return Err(RouterError::EmptyStrategy);
            }
            Plan::Tiers(tiers)
        }
    };

    Ok(evaluate_plans(dataset, policy, strategy.label(), |_| plan))
}

fn evaluate_plans<'a>(
    dataset: &OfflineTraceDataset,
    policy: &RouterPolicy,
    label: String,
    plan_for: impl Fn(usize) -> Plan<'a>,
) -> StrategySummary {
    let mut guard = DispatchGuard::default();
    let max_attempts = policy.max_retries.saturating_add(1);
    let mut task_results = Vec::with_capacity(dataset.tasks.len());
    let mut known_latencies = Vec::new();

    let mut first_pass_count = 0usize;
    let mut final_delivered_count = 0usize;
    let mut human_intervention_count = 0usize;
    let mut unknown_outcome_tasks = 0usize;
    let mut total_attempts = 0usize;
    let mut total_retries = 0usize;
    let mut known_cost_attempts = 0usize;
    let mut unknown_cost_attempts = 0usize;
    let mut known_cost_total = 0u64;

    for (index, task_id) in dataset.tasks.iter().enumerate() {
        let plan = plan_for(index);
        let mut remaining_budget = policy.budget_limit;
        let mut attempts = Vec::new();
        let mut task_known_cost = 0u64;
        let mut task_unknown_cost_attempts = 0usize;
        let mut task_latency = 0u64;
        let mut outcome = TaskOutcome::HumanInterventionRetriesExhausted;

        for attempt_idx in 0..max_attempts {
            let model = match plan {
                Plan::Repeat(model) => model,
                Plan::Tiers(tiers) => &tiers[(attempt_idx as usize).min(tiers.len() - 1)],
            };

            let reserve = policy.per_model_reserve.get(model).copied().unwrap_or(0);
            if remaining_budget < reserve {
                outcome = TaskOutcome::HumanInterventionBudgetExhausted;
                break;
            }

            let dispatch_key = format!("{model}#{}", attempt_idx + 1);
            if guard.try_register(task_id, &dispatch_key).is_err() {
                continue;
            }

            total_attempts += 1;
            if attempt_idx > 0 {
                total_retries += 1;
            }

            let Some(obs) = dataset.lookup(task_id, model) else {
                unknown_cost_attempts += 1;
                task_unknown_cost_attempts += 1;
                attempts.push(AttemptTrace {
                    attempt_index: attempt_idx + 1,
                    model: model.clone(),
                    dispatch_key,
                    passed: None,
                    latency_ms: None,
                    reserved: reserve,
                    known_cost: None,
                    error: Some(format!("missing offline trace entry for model `{model}`")),
                });
                outcome = TaskOutcome::UnknownMissingModel {
                    missing_model: model.clone(),
                };
                break;
            };

            task_latency = task_latency.saturating_add(obs.latency_ms);
            match obs.known_cost {
                Some(cost) => {
                    known_cost_attempts += 1;
                    known_cost_total = known_cost_total.saturating_add(cost);
                    task_known_cost = task_known_cost.saturating_add(cost);
                    remaining_budget = remaining_budget.saturating_sub(cost);
                }
                None => {
                    // Hold reservation conservatively when cost is unknown; never treat unknown as zero.
                    unknown_cost_attempts += 1;
                    task_unknown_cost_attempts += 1;
                    remaining_budget = remaining_budget.saturating_sub(reserve);
                }
            }

            attempts.push(AttemptTrace {
                attempt_index: attempt_idx + 1,
                model: model.clone(),
                dispatch_key,
                passed: Some(obs.passed),
                latency_ms: Some(obs.latency_ms),
                reserved: reserve,
                known_cost: obs.known_cost,
                error: obs.error.clone(),
            });

            if obs.passed {
                outcome = if attempt_idx == 0 {
                    TaskOutcome::DeliveredFirstPass
                } else {
                    TaskOutcome::DeliveredAfterRetry
                };
                break;
            }

            // Escalation never repeats its last tier.
            if matches!(plan, Plan::Tiers(tiers) if attempt_idx as usize + 1 >= tiers.len()) {
                outcome = TaskOutcome::HumanInterventionRetriesExhausted;
                break;
            }
        }

        let total_latency_ms = match &outcome {
            TaskOutcome::UnknownMissingModel { .. } => {
                unknown_outcome_tasks += 1;
                None
            }
            TaskOutcome::DeliveredFirstPass => {
                first_pass_count += 1;
                final_delivered_count += 1;
                known_latencies.push(task_latency);
                Some(task_latency)
            }
            TaskOutcome::DeliveredAfterRetry => {
                final_delivered_count += 1;
                known_latencies.push(task_latency);
                Some(task_latency)
            }
            TaskOutcome::HumanInterventionBudgetExhausted
            | TaskOutcome::HumanInterventionRetriesExhausted => {
                human_intervention_count += 1;
                if !attempts.is_empty() {
                    known_latencies.push(task_latency);
                    Some(task_latency)
                } else {
                    None
                }
            }
        };

        task_results.push(TaskResult {
            task_id: task_id.clone(),
            outcome,
            total_latency_ms,
            known_cost_total: task_known_cost,
            unknown_cost_attempts: task_unknown_cost_attempts,
            attempts,
        });
    }

    let total_tasks = dataset.tasks.len();
    let evaluated_tasks = total_tasks.saturating_sub(unknown_outcome_tasks);
    let pct = |num: usize, denom: usize| -> f64 {
        if denom == 0 {
            0.0
        } else {
            ((num as f64) * 10_000.0 / (denom as f64)).round() / 100.0
        }
    };

    let known_cost_per_delivered = if final_delivered_count > 0 && unknown_cost_attempts == 0 {
        Some(((known_cost_total as f64) * 100.0 / (final_delivered_count as f64)).round() / 100.0)
    } else if final_delivered_count > 0 {
        // Still expose partial known cost per delivered, while cost_coverage_pct flags incompleteness.
        Some(((known_cost_total as f64) * 100.0 / (final_delivered_count as f64)).round() / 100.0)
    } else {
        None
    };

    StrategySummary {
        strategy: label,
        data_origin: dataset.origin.clone(),
        total_tasks,
        evaluated_tasks,
        unknown_outcome_tasks,
        first_pass_count,
        first_pass_rate_pct: pct(first_pass_count, evaluated_tasks),
        final_delivered_count,
        final_delivery_rate_pct: pct(final_delivered_count, evaluated_tasks),
        human_intervention_count,
        human_intervention_rate_pct: pct(human_intervention_count, evaluated_tasks),
        total_attempts,
        total_retries,
        avg_retries_per_task: if total_tasks == 0 {
            0.0
        } else {
            ((total_retries as f64) * 100.0 / (total_tasks as f64)).round() / 100.0
        },
        duplicate_dispatches_rejected: guard.rejected_count(),
        latency_p50_ms: percentile_nearest_rank(&mut known_latencies, 50),
        latency_p95_ms: percentile_nearest_rank(&mut known_latencies, 95),
        budget_unit: policy.budget_unit.clone(),
        known_cost_attempts,
        unknown_cost_attempts,
        cost_coverage_pct: pct(known_cost_attempts, total_attempts),
        known_cost_total,
        known_cost_per_delivered,
        tasks: task_results,
    }
}

/// Compare baseline strategy against candidate strategy on the exact same offline dataset and policy.
pub fn compare_strategies(
    dataset: &OfflineTraceDataset,
    baseline: &RoutingStrategy,
    candidate: &RoutingStrategy,
    policy: &RouterPolicy,
) -> Result<ComparisonReport, RouterError> {
    let base_summary = evaluate_strategy(dataset, baseline, policy)?;
    let cand_summary = evaluate_strategy(dataset, candidate, policy)?;
    Ok(ComparisonReport {
        ok: true,
        data_origin: dataset.origin.clone(),
        is_mock_offline_trace: dataset.origin.contains("mock") || dataset.origin.contains("offline"),
        disclaimer: "Offline synthetic trace comparison only; does NOT represent real model quality, API spend, or subscription quota savings.".into(),
        baseline: base_summary,
        candidate: cand_summary,
    })
}

fn percentile_nearest_rank(values: &mut [u64], pct: usize) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let rank = (pct * values.len()).div_ceil(100).max(1);
    values.get(rank - 1).copied()
}
