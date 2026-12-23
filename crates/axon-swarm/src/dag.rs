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

        let mut by_id = BTreeMap::new();
        let mut seen_ids_ci: BTreeSet<String> = BTreeSet::new();
        for (i, t) in self.tasks.iter().enumerate() {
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
            by_id.insert(id.as_str(), i);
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
        let mut parents = vec![Vec::new(); self.tasks.len()];
        let mut indeg: BTreeMap<String, usize> = BTreeMap::new();
        let mut dependents: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (i, t) in self.tasks.iter().enumerate() {
            indeg.entry(t.task_id.clone()).or_insert(0);
            let mut seen_deps = BTreeSet::new();
            for dep in &t.depends_on {
                let Some(&parent) = by_id.get(dep.as_str()) else {
                    return Err(SwarmError::MissingDependency {
                        task_id: t.task_id.clone(),
                        dependency: dep.clone(),
                    });
                };
                if seen_deps.insert(parent) {
                    parents[i].push(parent);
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
                visited_order.push(by_id[id.as_str()]);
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

        self.validate_ownership(&visited_order, &parents)?;
        Ok(waves)
    }

    fn validate_ownership(
        &self,
        order: &[usize],
        parents: &[Vec<usize>],
    ) -> Result<(), SwarmError> {
        // Preserve the first spelling in each task's BTreeSet for diagnostics.
        let mut owners: BTreeMap<String, Vec<(usize, &str)>> = BTreeMap::new();
        for (i, task) in self.tasks.iter().enumerate() {
            for file in &task.owned_files {
                let group = owners.entry(norm_ci(file)).or_default();
                if group.last().is_none_or(|&(last, _)| last != i) {
                    group.push((i, file));
                }
            }
        }

        // Borrow the suffixes instead of materializing every pair on a hot path.
        let mut later = BTreeMap::new();
        for group in owners.values() {
            for pos in 1..group.len() {
                let i = group[pos - 1].0;
                later.entry(i).or_insert_with(Vec::new).push(&group[pos..]);
            }
        }
        let sources: Vec<_> = later.into_iter().collect();
        if sources.is_empty() {
            return Ok(());
        }

        // Each bit represents one earlier input owner. Propagate in separate
        // directions so siblings never become ordered via a common ancestor.
        let mut ancestors = vec![0u64; order.len()];
        let mut descendants = vec![0u64; order.len()];
        for batch in sources.chunks(u64::BITS as usize) {
            ancestors.fill(0);
            descendants.fill(0);
            for (bit, (i, _)) in batch.iter().enumerate() {
                ancestors[*i] = 1 << bit;
                descendants[*i] = 1 << bit;
            }
            for &child in order {
                for &parent in &parents[child] {
                    ancestors[child] |= ancestors[parent];
                }
            }
            for &child in order.iter().rev() {
                for &parent in &parents[child] {
                    descendants[parent] |= descendants[child];
                }
            }

            // Sources are in input order. For each path only the first
            // unordered later owner can win the original (i, j, raw path) tie.
            for (bit, (i, groups)) in batch.iter().enumerate() {
                let conflict = groups
                    .iter()
                    .filter_map(|group| {
                        group
                            .iter()
                            .copied()
                            .find(|&(j, _)| (ancestors[j] | descendants[j]) & (1 << bit) == 0)
                    })
                    .min();
                if let Some((j, path)) = conflict {
                    return Err(SwarmError::OwnershipConflict {
                        task_a: self.tasks[*i].task_id.clone(),
                        task_b: self.tasks[j].task_id.clone(),
                        path: path.to_owned(),
                    });
                }
            }
        }
        Ok(())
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
