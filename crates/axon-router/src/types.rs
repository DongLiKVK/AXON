//! Types for offline routing strategy evaluation and strict unknown-outcome honesty.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Routing strategy under evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "strategy", rename_all = "snake_case")]
pub enum RoutingStrategy {
    SingleModel { model: String },
    LowCostEscalate { tiers: Vec<String> },
}

impl RoutingStrategy {
    pub fn label(&self) -> String {
        match self {
            Self::SingleModel { model } => format!("single_model:{model}"),
            Self::LowCostEscalate { tiers } => format!("low_cost_escalate:{}", tiers.join("->")),
        }
    }
}

/// Guardrail policy governing retries, budget ceiling, and per-model reservation estimates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouterPolicy {
    pub max_retries: u32,
    pub budget_unit: String,
    pub budget_limit: u64,
    pub per_model_reserve: BTreeMap<String, u64>,
}

/// Recorded observation for one `(task_id, model)` pair in an offline trace dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfflineModelTrace {
    pub passed: bool,
    pub latency_ms: u64,
    /// Explicit known cost in `budget_unit`, or `None` when cost is unknown (never coerced to 0).
    pub known_cost: Option<u64>,
    pub error: Option<String>,
}

/// Offline trace dataset used for reproducible A/B strategy comparisons.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfflineTraceDataset {
    pub origin: String,
    pub tasks: Vec<String>,
    /// Keyed by `(task_id, model)`. Absent entries remain strictly unknown.
    pub entries: BTreeMap<String, BTreeMap<String, OfflineModelTrace>>,
}

impl OfflineTraceDataset {
    pub fn lookup(&self, task_id: &str, model: &str) -> Option<&OfflineModelTrace> {
        self.entries.get(task_id)?.get(model)
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RouterError {
    #[error("duplicate dispatch rejected for task `{task_id}` key `{dispatch_key}`")]
    DuplicateDispatch {
        task_id: String,
        dispatch_key: String,
    },

    #[error("routing strategy has no models configured")]
    EmptyStrategy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TaskOutcome {
    DeliveredFirstPass,
    DeliveredAfterRetry,
    HumanInterventionBudgetExhausted,
    HumanInterventionRetriesExhausted,
    UnknownMissingModel { missing_model: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptTrace {
    pub attempt_index: u32,
    pub model: String,
    pub dispatch_key: String,
    pub passed: Option<bool>,
    pub latency_ms: Option<u64>,
    pub reserved: u64,
    pub known_cost: Option<u64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskResult {
    pub task_id: String,
    pub outcome: TaskOutcome,
    pub total_latency_ms: Option<u64>,
    pub known_cost_total: u64,
    pub unknown_cost_attempts: usize,
    pub attempts: Vec<AttemptTrace>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategySummary {
    pub strategy: String,
    pub data_origin: String,
    pub total_tasks: usize,
    pub evaluated_tasks: usize,
    pub unknown_outcome_tasks: usize,
    pub first_pass_count: usize,
    pub first_pass_rate_pct: f64,
    pub final_delivered_count: usize,
    pub final_delivery_rate_pct: f64,
    pub human_intervention_count: usize,
    pub human_intervention_rate_pct: f64,
    pub total_attempts: usize,
    pub total_retries: usize,
    pub avg_retries_per_task: f64,
    pub duplicate_dispatches_rejected: usize,
    pub latency_p50_ms: Option<u64>,
    pub latency_p95_ms: Option<u64>,
    pub budget_unit: String,
    pub known_cost_attempts: usize,
    pub unknown_cost_attempts: usize,
    pub cost_coverage_pct: f64,
    pub known_cost_total: u64,
    pub known_cost_per_delivered: Option<f64>,
    pub tasks: Vec<TaskResult>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComparisonReport {
    pub ok: bool,
    pub data_origin: String,
    pub is_mock_offline_trace: bool,
    pub disclaimer: String,
    pub baseline: StrategySummary,
    pub candidate: StrategySummary,
}
