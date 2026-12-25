//! Types for offline routing strategy evaluation and strict unknown-outcome honesty.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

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
    /// Parse a `->`-delimited tier list, trimming whitespace and dropping empty segments.
    pub fn parse_tiers(raw: &str) -> Result<Vec<String>, RouterError> {
        let tiers: Vec<String> = raw
            .split("->")
            .map(str::trim)
            .filter(|tier| !tier.is_empty())
            .map(str::to_owned)
            .collect();
        if tiers.is_empty() {
            return Err(RouterError::EmptyStrategy);
        }
        Ok(tiers)
    }

    /// Return a normalized copy with trimmed model/tier names and empty tier entries removed.
    pub fn normalized(&self) -> Result<Self, RouterError> {
        match self {
            Self::SingleModel { model } => {
                let trimmed = model.trim();
                if trimmed.is_empty() {
                    return Err(RouterError::EmptyStrategy);
                }
                Ok(Self::SingleModel {
                    model: trimmed.to_string(),
                })
            }
            Self::LowCostEscalate { tiers } => {
                let cleaned: Vec<String> = tiers
                    .iter()
                    .map(|tier| tier.trim())
                    .filter(|tier| !tier.is_empty())
                    .map(str::to_owned)
                    .collect();
                if cleaned.is_empty() {
                    return Err(RouterError::EmptyStrategy);
                }
                Ok(Self::LowCostEscalate { tiers: cleaned })
            }
        }
    }

    /// Format a canonical strategy label, trimming whitespace and omitting empty tier entries.
    pub fn label(&self) -> String {
        match self {
            Self::SingleModel { model } => format!("single_model:{}", model.trim()),
            Self::LowCostEscalate { tiers } => {
                let cleaned: Vec<&str> = tiers
                    .iter()
                    .map(|tier| tier.trim())
                    .filter(|tier| !tier.is_empty())
                    .collect();
                format!("low_cost_escalate:{}", cleaned.join("->"))
            }
        }
    }

    /// Parse a strategy label (`single_model:<model>` or `low_cost_escalate:<t1>-><t2>`).
    ///
    /// Strategy prefixes are matched ASCII case-insensitively while preserving model/tier case.
    pub fn parse_label(raw: &str) -> Result<Self, RouterError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(RouterError::EmptyStrategy);
        }
        let Some((kind, rest)) = trimmed.split_once(':') else {
            return Err(RouterError::InvalidStrategy {
                input: raw.to_string(),
            });
        };
        match kind.trim().to_ascii_lowercase().as_str() {
            "single_model" => {
                let model = rest.trim();
                if model.is_empty() {
                    return Err(RouterError::EmptyStrategy);
                }
                Ok(Self::SingleModel {
                    model: model.to_string(),
                })
            }
            "low_cost_escalate" => Ok(Self::LowCostEscalate {
                tiers: Self::parse_tiers(rest)?,
            }),
            _ => Err(RouterError::InvalidStrategy {
                input: raw.to_string(),
            }),
        }
    }
}

impl fmt::Display for RoutingStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.label())
    }
}

impl FromStr for RoutingStrategy {
    type Err = RouterError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_label(s)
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

    #[error("invalid routing strategy format: `{input}`")]
    InvalidStrategy { input: String },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_trims_whitespace_and_omits_empty_tiers() {
        let single = RoutingStrategy::SingleModel {
            model: "  GPT-4o  ".into(),
        };
        assert_eq!(single.label(), "single_model:GPT-4o");
        assert_eq!(single.to_string(), "single_model:GPT-4o");

        let empty_single = RoutingStrategy::SingleModel {
            model: "   ".into(),
        };
        assert_eq!(empty_single.label(), "single_model:");

        let escalate = RoutingStrategy::LowCostEscalate {
            tiers: vec![
                "  cheap ".into(),
                "   ".into(),
                "\tStrong\n".into(),
                "".into(),
            ],
        };
        assert_eq!(escalate.label(), "low_cost_escalate:cheap->Strong");

        let empty_tiers = RoutingStrategy::LowCostEscalate { tiers: vec![] };
        assert_eq!(empty_tiers.label(), "low_cost_escalate:");

        let blank_tiers = RoutingStrategy::LowCostEscalate {
            tiers: vec![" ".into(), "\t".into()],
        };
        assert_eq!(blank_tiers.label(), "low_cost_escalate:");
    }

    #[test]
    fn parse_label_handles_whitespace_case_and_empty_tiers() {
        let single: RoutingStrategy = "  SINGLE_MODEL :  Claude-3.5  ".parse().unwrap();
        assert_eq!(
            single,
            RoutingStrategy::SingleModel {
                model: "Claude-3.5".into(),
            }
        );
        assert_eq!(single.label().parse::<RoutingStrategy>().unwrap(), single);

        let escalate: RoutingStrategy = "  Low_Cost_Escalate :  Cheap ->  -> Strong  "
            .parse()
            .unwrap();
        assert_eq!(
            escalate,
            RoutingStrategy::LowCostEscalate {
                tiers: vec!["Cheap".into(), "Strong".into()],
            }
        );
        assert_eq!(
            escalate.label().parse::<RoutingStrategy>().unwrap(),
            escalate
        );

        assert_eq!(
            RoutingStrategy::parse_label(""),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::parse_label("   "),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::parse_label("single_model:   "),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::parse_label("low_cost_escalate:"),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::parse_label("low_cost_escalate:  ->  "),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::parse_tiers(" ->  -> "),
            Err(RouterError::EmptyStrategy)
        );

        assert_eq!(
            RoutingStrategy::parse_label("unknown:foo"),
            Err(RouterError::InvalidStrategy {
                input: "unknown:foo".into(),
            })
        );
        assert_eq!(
            RoutingStrategy::parse_label("no_colon"),
            Err(RouterError::InvalidStrategy {
                input: "no_colon".into(),
            })
        );
    }

    #[test]
    fn normalized_rejects_empty_and_cleans_whitespace() {
        assert_eq!(
            RoutingStrategy::SingleModel {
                model: "  ".into(),
            }
            .normalized(),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::LowCostEscalate { tiers: vec![] }.normalized(),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::LowCostEscalate {
                tiers: vec![" \t ".into()],
            }
            .normalized(),
            Err(RouterError::EmptyStrategy)
        );
        assert_eq!(
            RoutingStrategy::LowCostEscalate {
                tiers: vec![" cheap ".into(), "".into(), " Strong ".into()],
            }
            .normalized(),
            Ok(RoutingStrategy::LowCostEscalate {
                tiers: vec!["cheap".into(), "Strong".into()],
            })
        );
    }
}
