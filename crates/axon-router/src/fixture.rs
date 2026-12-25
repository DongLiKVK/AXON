//! Built-in offline synthetic trace dataset (explicitly tagged `offline_mock_trace`).

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use crate::types::{OfflineModelTrace, OfflineTraceDataset, RouterPolicy};

/// Validation errors returned when loading or checking an offline trace fixture.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FixtureValidationError {
    #[error("offline trace fixture origin must not be empty")]
    EmptyOrigin,

    #[error("offline trace fixture must contain at least one task")]
    EmptyTasks,

    #[error("offline trace fixture task id at index {index} must not be empty")]
    BlankTaskId { index: usize },

    #[error("offline trace fixture contains duplicate task id `{task_id}`")]
    DuplicateTaskId { task_id: String },

    #[error("offline trace fixture is missing entries for task `{task_id}`")]
    MissingTaskEntry { task_id: String },

    #[error("offline trace fixture has no model observations for task `{task_id}`")]
    EmptyTaskEntry { task_id: String },

    #[error("offline trace fixture has blank model name for task `{task_id}`")]
    BlankModelName { task_id: String },

    #[error("offline trace fixture has entry for undeclared task `{task_id}`")]
    OrphanTaskEntry { task_id: String },
}

/// Validate an offline trace dataset before strategy evaluation.
///
/// Rejects empty origins, empty task lists, blank or duplicate task IDs,
/// missing or empty task entry maps, blank model keys, and orphan entries.
/// Deliberately preserves missing individual model observations and unknown
/// costs (`None`) so strict unknown-outcome honesty remains intact.
pub fn validate_offline_trace(
    dataset: &OfflineTraceDataset,
) -> Result<(), FixtureValidationError> {
    if dataset.origin.trim().is_empty() {
        return Err(FixtureValidationError::EmptyOrigin);
    }
    if dataset.tasks.is_empty() {
        return Err(FixtureValidationError::EmptyTasks);
    }

    let mut seen_tasks = BTreeSet::new();
    for (index, task_id) in dataset.tasks.iter().enumerate() {
        if task_id.trim().is_empty() {
            return Err(FixtureValidationError::BlankTaskId { index });
        }
        if !seen_tasks.insert(task_id.as_str()) {
            return Err(FixtureValidationError::DuplicateTaskId {
                task_id: task_id.clone(),
            });
        }

        let Some(models) = dataset.entries.get(task_id) else {
            return Err(FixtureValidationError::MissingTaskEntry {
                task_id: task_id.clone(),
            });
        };
        if models.is_empty() {
            return Err(FixtureValidationError::EmptyTaskEntry {
                task_id: task_id.clone(),
            });
        }
        if models.keys().any(|model| model.trim().is_empty()) {
            return Err(FixtureValidationError::BlankModelName {
                task_id: task_id.clone(),
            });
        }
    }

    for entry_task_id in dataset.entries.keys() {
        if !seen_tasks.contains(entry_task_id.as_str()) {
            return Err(FixtureValidationError::OrphanTaskEntry {
                task_id: entry_task_id.clone(),
            });
        }
    }

    Ok(())
}

/// Validate and return an offline trace fixture for evaluation.
pub fn load_offline_trace(
    dataset: OfflineTraceDataset,
) -> Result<OfflineTraceDataset, FixtureValidationError> {
    validate_offline_trace(&dataset)?;
    Ok(dataset)
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_offline_trace_passes_validation_and_preserves_unknowns() {
        let dataset = load_offline_trace(builtin_offline_trace()).unwrap();
        assert_eq!(dataset.tasks.len(), 8);
        assert_eq!(
            dataset
                .lookup("mock-unknown-cost", "cheap")
                .and_then(|t| t.known_cost),
            None
        );
        assert!(dataset.lookup("mock-missing-strong", "strong").is_none());
    }

    #[test]
    fn rejects_empty_tasks_and_missing_entries() {
        let empty_tasks = OfflineTraceDataset {
            origin: "offline_mock_trace".into(),
            tasks: Vec::new(),
            entries: BTreeMap::new(),
        };
        assert_eq!(
            load_offline_trace(empty_tasks),
            Err(FixtureValidationError::EmptyTasks)
        );

        let missing_entry = OfflineTraceDataset {
            origin: "offline_mock_trace".into(),
            tasks: vec!["task-missing".into()],
            entries: BTreeMap::new(),
        };
        assert_eq!(
            validate_offline_trace(&missing_entry),
            Err(FixtureValidationError::MissingTaskEntry {
                task_id: "task-missing".into(),
            })
        );

        let empty_models = OfflineTraceDataset {
            origin: "offline_mock_trace".into(),
            tasks: vec!["task-empty-models".into()],
            entries: BTreeMap::from([("task-empty-models".into(), BTreeMap::new())]),
        };
        assert_eq!(
            validate_offline_trace(&empty_models),
            Err(FixtureValidationError::EmptyTaskEntry {
                task_id: "task-empty-models".into(),
            })
        );
    }

    #[test]
    fn rejects_blank_duplicate_and_orphan_fixture_entries() {
        let mut blank_origin = builtin_offline_trace();
        blank_origin.origin = "   ".into();
        assert_eq!(
            validate_offline_trace(&blank_origin),
            Err(FixtureValidationError::EmptyOrigin)
        );

        let blank_task = OfflineTraceDataset {
            origin: "offline_mock_trace".into(),
            tasks: vec!["  ".into()],
            entries: BTreeMap::new(),
        };
        assert_eq!(
            validate_offline_trace(&blank_task),
            Err(FixtureValidationError::BlankTaskId { index: 0 })
        );

        let mut duplicate_task = builtin_offline_trace();
        duplicate_task.tasks.push("mock-l1-a".into());
        assert_eq!(
            validate_offline_trace(&duplicate_task),
            Err(FixtureValidationError::DuplicateTaskId {
                task_id: "mock-l1-a".into(),
            })
        );

        let blank_model = OfflineTraceDataset {
            origin: "offline_mock_trace".into(),
            tasks: vec!["task-1".into()],
            entries: BTreeMap::from([(
                "task-1".into(),
                BTreeMap::from([(" \t ".into(), trace(true, 100, Some(1), None))]),
            )]),
        };
        assert_eq!(
            validate_offline_trace(&blank_model),
            Err(FixtureValidationError::BlankModelName {
                task_id: "task-1".into(),
            })
        );

        let mut orphan_entry = builtin_offline_trace();
        orphan_entry.entries.insert(
            "undeclared-task".into(),
            BTreeMap::from([("cheap".into(), trace(true, 100, Some(1), None))]),
        );
        assert_eq!(
            validate_offline_trace(&orphan_entry),
            Err(FixtureValidationError::OrphanTaskEntry {
                task_id: "undeclared-task".into(),
            })
        );
    }
}
