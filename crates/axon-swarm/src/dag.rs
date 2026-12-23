//! DAG validation, topological wave scheduling, and strict file-ownership guards.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Typed errors returned by `axon-swarm`.
#[derive(Debug, Error)]
pub enum SwarmError {
    #[error("DAG must contain at least one task")]
    EmptyDag,

    #[error("duplicate task id in DAG: {0}")]
    DuplicateTask(String),

    #[error("task `{task_id}` depends on unknown task `{dependency}`")]
    MissingDependency { task_id: String, dependency: String },

    #[error("task `{task_id}` must declare at least one owned file")]
    EmptyOwnedFiles { task_id: String },

    #[error("invalid owned file path `{path}` for task `{task_id}`: {reason}")]
    InvalidOwnedPath {
        task_id: String,
        path: String,
        reason: String,
    },

    #[error("dependency cycle detected involving: {tasks:?}")]
    CycleDetected { tasks: Vec<String> },

    #[error("concurrent ownership conflict between `{task_a}` and `{task_b}` on `{path}`")]
    OwnershipConflict {
        task_a: String,
        task_b: String,
        path: String,
    },

    #[error("worker `{task_id}` modified files outside declared ownership: {unexpected_files:?}")]
    OwnedFilesViolation {
        task_id: String,
        unexpected_files: Vec<String>,
    },

    #[error("user has uncommitted edits overlapping swarm-owned files: {overlapping:?}")]
    UserEditOverlap { overlapping: Vec<String> },

    #[error("git command failed (`git {args}`): {stderr}")]
    GitFailed { args: String, stderr: String },

    #[error("store error: {0}")]
    Store(#[from] axon_store::StoreError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("swarm invariant failed: {0}")]
    Invariant(String),
}

/// Specification for one task node inside a [`SwarmDag`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DagTaskSpec {
    pub task_id: String,
    pub title: String,
    pub depends_on: Vec<String>,
    pub owned_files: BTreeSet<String>,
    pub budget_unit: String,
    pub reserve_amount: u64,
}

/// Validated multi-worker DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwarmDag {
    pub tasks: Vec<DagTaskSpec>,
}

impl SwarmDag {
    /// Validate acyclicity, dependencies, paths, and disjoint ownership across concurrent tasks.
    ///
    /// Returns topological execution waves (`Vec<Vec<task_id>>`).
    pub fn validate(&self) -> Result<Vec<Vec<String>>, SwarmError> {
        if self.tasks.is_empty() {
            return Err(SwarmError::EmptyDag);
        }

        let mut by_id: BTreeMap<String, &DagTaskSpec> = BTreeMap::new();
        let mut seen_ids_ci: BTreeSet<String> = BTreeSet::new();
        for t in &self.tasks {
            let id = &t.task_id;
            if id.trim().is_empty() {
                return Err(SwarmError::Invariant("task_id must not be empty".into()));
            }
            if id.len() > 80
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(SwarmError::Invariant(format!(
                    "unsafe task_id `{id}`: must be 1..=80 ASCII alphanumeric, `-`, or `_` characters"
                )));
            }
            if !seen_ids_ci.insert(norm_ci(id)) {
                return Err(SwarmError::DuplicateTask(id.clone()));
            }
            by_id.insert(id.clone(), t);
            if t.owned_files.is_empty() {
                return Err(SwarmError::EmptyOwnedFiles {
                    task_id: id.clone(),
                });
            }
            let mut seen_owned_ci: BTreeSet<String> = BTreeSet::new();
            for f in &t.owned_files {
                crate::validate_candidate_path(f).map_err(|err| SwarmError::InvalidOwnedPath {
                    task_id: id.clone(),
                    path: f.clone(),
                    reason: match err {
                        SwarmError::Invariant(reason) => reason,
                        other => other.to_string(),
                    },
                })?;
                if !seen_owned_ci.insert(norm_ci(f)) {
                    return Err(SwarmError::InvalidOwnedPath {
                        task_id: id.clone(),
                        path: f.clone(),
                        reason: format!("duplicate case-insensitive owned path `{f}`"),
                    });
                }
            }
        }

        // Build adjacency + in-degree maps.
        let mut indeg: BTreeMap<String, usize> = BTreeMap::new();
        let mut dependents: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for t in &self.tasks {
            indeg.entry(t.task_id.clone()).or_insert(0);
            let mut seen_deps = BTreeSet::new();
            for dep in &t.depends_on {
                if !by_id.contains_key(dep) {
                    return Err(SwarmError::MissingDependency {
                        task_id: t.task_id.clone(),
                        dependency: dep.clone(),
                    });
                }
                if seen_deps.insert(dep) {
                    *indeg.entry(t.task_id.clone()).or_insert(0) += 1;
                    dependents
                        .entry(dep.clone())
                        .or_default()
                        .push(t.task_id.clone());
                }
            }
        }

        // Kahn topological layering.
        let mut queue: VecDeque<String> = indeg
            .iter()
            .filter(|&(_, d)| *d == 0)
            .map(|(id, _)| id.clone())
            .collect();
        let mut waves = Vec::new();
        let mut visited_order = Vec::new();

        while !queue.is_empty() {
            let mut wave: Vec<String> = queue.drain(..).collect();
            wave.sort();
            let mut next_ready = Vec::new();
            for id in &wave {
                visited_order.push(id.clone());
                if let Some(children) = dependents.get(id) {
                    for c in children {
                        if let Some(d) = indeg.get_mut(c) {
                            *d -= 1;
                            if *d == 0 {
                                next_ready.push(c.clone());
                            }
                        }
                    }
                }
            }
            waves.push(wave);
            queue.extend(next_ready);
        }

        if visited_order.len() != self.tasks.len() {
            let remaining: Vec<String> = indeg
                .into_iter()
                .filter(|(_, d)| *d > 0)
                .map(|(id, _)| id)
                .collect();
            return Err(SwarmError::CycleDetected { tasks: remaining });
        }

        // Compute transitive ancestor sets in topological order.
        let mut ancestors: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for id in &visited_order {
            let mut set = BTreeSet::new();
            for dep in &by_id[id].depends_on {
                set.insert(dep.clone());
                if let Some(dep_anc) = ancestors.get(dep) {
                    set.extend(dep_anc.iter().cloned());
                }
            }
            ancestors.insert(id.clone(), set);
        }

        // Reject overlapping owned_files between any pair of potentially concurrent tasks.
        for i in 0..self.tasks.len() {
            for j in (i + 1)..self.tasks.len() {
                let a = &self.tasks[i];
                let b = &self.tasks[j];
                let ordered = ancestors[&a.task_id].contains(&b.task_id)
                    || ancestors[&b.task_id].contains(&a.task_id);
                if ordered {
                    continue;
                }
                let a_norm: BTreeSet<String> = a.owned_files.iter().map(|s| norm_ci(s)).collect();
                for bf in &b.owned_files {
                    if a_norm.contains(&norm_ci(bf)) {
                        return Err(SwarmError::OwnershipConflict {
                            task_a: a.task_id.clone(),
                            task_b: b.task_id.clone(),
                            path: bf.clone(),
                        });
                    }
                }
            }
        }

        Ok(waves)
    }
}

/// Enforce that every changed file reported by a worker diff lies within its declared `owned_files`.
pub fn verify_diff_within_ownership(
    task_id: &str,
    changed_files: &[String],
    owned_files: &BTreeSet<String>,
) -> Result<(), SwarmError> {
    let owned_ci: BTreeSet<String> = owned_files.iter().map(|s| norm_ci(s)).collect();
    let unexpected: Vec<String> = changed_files
        .iter()
        .filter(|f| !owned_ci.contains(&norm_ci(f)))
        .cloned()
        .collect();
    if unexpected.is_empty() {
        Ok(())
    } else {
        Err(SwarmError::OwnedFilesViolation {
            task_id: task_id.to_string(),
            unexpected_files: unexpected,
        })
    }
}

pub(crate) fn norm_ci(raw: &str) -> String {
    raw.replace('\\', "/").to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_task(id: &str, deps: &[&str], owned: &[&str]) -> DagTaskSpec {
        DagTaskSpec {
            task_id: id.to_string(),
            title: format!("task {id}"),
            depends_on: deps.iter().map(|s| s.to_string()).collect(),
            owned_files: owned.iter().map(|s| s.to_string()).collect(),
            budget_unit: "tokens".to_string(),
            reserve_amount: 100,
        }
    }

    #[test]
    fn rejects_case_insensitive_duplicate_task_ids() {
        let dag = SwarmDag {
            tasks: vec![
                make_task("Task-Alpha", &[], &["src/a.rs"]),
                make_task("task-alpha", &[], &["src/b.rs"]),
            ],
        };
        assert!(matches!(
            dag.validate(),
            Err(SwarmError::DuplicateTask(id)) if id == "task-alpha"
        ));
    }

    #[test]
    fn rejects_task_id_with_spaces() {
        let dag = SwarmDag {
            tasks: vec![make_task("task 1", &[], &["src/a.rs"])],
        };
        assert!(matches!(dag.validate(), Err(SwarmError::Invariant(_))));
    }

    #[test]
    fn rejects_protected_target_path() {
        let dag = SwarmDag {
            tasks: vec![make_task("t1", &[], &["target/debug/out.txt"])],
        };
        assert!(matches!(
            dag.validate(),
            Err(SwarmError::InvalidOwnedPath { task_id, path, .. })
                if task_id == "t1" && path == "target/debug/out.txt"
        ));
    }

    #[test]
    fn rejects_case_insensitive_duplicate_owned_files_in_single_task() {
        let dag = SwarmDag {
            tasks: vec![make_task("t1", &[], &["src/Lib.rs", "src/lib.rs"])],
        };
        assert!(matches!(
            dag.validate(),
            Err(SwarmError::InvalidOwnedPath { task_id, .. }) if task_id == "t1"
        ));
    }

    #[test]
    fn rejects_concurrent_case_insensitive_ownership_conflict() {
        let dag = SwarmDag {
            tasks: vec![
                make_task("t1", &[], &["src/Foo.rs"]),
                make_task("t2", &[], &["src/foo.rs"]),
            ],
        };
        assert!(matches!(
            dag.validate(),
            Err(SwarmError::OwnershipConflict { task_a, task_b, .. })
                if task_a == "t1" && task_b == "t2"
        ));
    }

    #[test]
    fn allows_dependency_ordered_file_reuse() {
        let dag = SwarmDag {
            tasks: vec![
                make_task("t1", &[], &["src/shared.rs"]),
                make_task("t2", &["t1"], &["src/shared.rs"]),
            ],
        };
        let waves = dag.validate().expect("ordered reuse should succeed");
        assert_eq!(waves, vec![vec!["t1".to_string()], vec!["t2".to_string()]]);
    }
}
