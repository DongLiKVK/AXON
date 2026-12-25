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

/// Specification for one task node inside a [`DualEdgeDag`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DualEdgeTaskSpec {
    pub task_id: String,
    pub title: String,
    #[serde(alias = "dependsOn", default)]
    pub depends: Vec<String>,
    #[serde(default)]
    pub integration_depends: Vec<String>,
    pub owned_files: BTreeSet<String>,
    pub budget_unit: String,
    pub reserve_amount: u64,
}

/// Validated multi-worker DAG separating execution dependencies from integration dependencies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DualEdgeDag {
    pub tasks: Vec<DualEdgeTaskSpec>,
}

/// Validated execution and integration plan produced by [`DualEdgeDag::validate`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DualEdgePlan {
    pub execution_waves: Vec<Vec<String>>,
    pub integration_waves: Vec<Vec<String>>,
    pub integration_order: Vec<String>,
    pub integration_depends: BTreeMap<String, Vec<String>>,
}

impl SwarmDag {
    /// Validate acyclicity, dependencies, paths, and disjoint ownership across concurrent tasks.
    ///
    /// Returns topological execution waves (`Vec<Vec<task_id>>`).
    pub fn validate(&self) -> Result<Vec<Vec<String>>, SwarmError> {
        let task_ids: Vec<&str> = self.tasks.iter().map(|t| t.task_id.as_str()).collect();
        let owned_sets: Vec<&BTreeSet<String>> =
            self.tasks.iter().map(|t| &t.owned_files).collect();
        let by_id = validate_task_basics(&task_ids, &owned_sets)?;

        let mut parents = vec![Vec::new(); self.tasks.len()];
        for (i, t) in self.tasks.iter().enumerate() {
            let mut seen = BTreeSet::new();
            resolve_dep_indices(
                &t.task_id,
                &t.depends_on,
                &by_id,
                &mut seen,
                &mut parents[i],
            )?;
        }

        let (waves, visited_order) = kahn_waves(&task_ids, &by_id, &parents)?;
        validate_ownership_sets(&task_ids, &owned_sets, &visited_order, &parents)?;
        Ok(waves)
    }

    /// Validate this DAG together with additional integration-only dependencies.
    pub fn validate_with_integration(
        &self,
        integration_depends: &BTreeMap<String, Vec<String>>,
    ) -> Result<DualEdgePlan, SwarmError> {
        if self.tasks.is_empty() {
            return Err(SwarmError::EmptyDag);
        }
        let known: BTreeSet<&str> = self.tasks.iter().map(|t| t.task_id.as_str()).collect();
        for task_id in integration_depends.keys() {
            if !known.contains(task_id.as_str()) {
                return Err(SwarmError::Invariant(format!(
                    "integration_depends references unknown task `{task_id}`"
                )));
            }
        }
        let tasks = self
            .tasks
            .iter()
            .map(|t| DualEdgeTaskSpec {
                task_id: t.task_id.clone(),
                title: t.title.clone(),
                depends: t.depends_on.clone(),
                integration_depends: integration_depends
                    .get(&t.task_id)
                    .cloned()
                    .unwrap_or_default(),
                owned_files: t.owned_files.clone(),
                budget_unit: t.budget_unit.clone(),
                reserve_amount: t.reserve_amount,
            })
            .collect();
        DualEdgeDag { tasks }.validate()
    }
}

impl DualEdgeDag {
    /// Validate execution and integration edges, acyclicity across the union graph,
    /// and disjoint ownership across execution-concurrent tasks.
    pub fn validate(&self) -> Result<DualEdgePlan, SwarmError> {
        let task_ids: Vec<&str> = self.tasks.iter().map(|t| t.task_id.as_str()).collect();
        let owned_sets: Vec<&BTreeSet<String>> =
            self.tasks.iter().map(|t| &t.owned_files).collect();
        let by_id = validate_task_basics(&task_ids, &owned_sets)?;

        let mut exec_parents = vec![Vec::new(); self.tasks.len()];
        let mut integ_parents = vec![Vec::new(); self.tasks.len()];
        let mut plan_integration_depends = BTreeMap::new();

        for (i, t) in self.tasks.iter().enumerate() {
            let mut seen_exec = BTreeSet::new();
            resolve_dep_indices(
                &t.task_id,
                &t.depends,
                &by_id,
                &mut seen_exec,
                &mut exec_parents[i],
            )?;

            let mut seen_integ = seen_exec;
            integ_parents[i] = exec_parents[i].clone();
            resolve_dep_indices(
                &t.task_id,
                &t.integration_depends,
                &by_id,
                &mut seen_integ,
                &mut integ_parents[i],
            )?;

            let mut deps_sorted: Vec<String> = integ_parents[i]
                .iter()
                .map(|&p| self.tasks[p].task_id.clone())
                .collect();
            deps_sorted.sort();
            plan_integration_depends.insert(t.task_id.clone(), deps_sorted);
        }

        let (execution_waves, exec_order) = kahn_waves(&task_ids, &by_id, &exec_parents)?;
        let (integration_waves, _) = kahn_waves(&task_ids, &by_id, &integ_parents)?;
        validate_ownership_sets(&task_ids, &owned_sets, &exec_order, &exec_parents)?;
        let integration_order = integration_waves.iter().flatten().cloned().collect();

        Ok(DualEdgePlan {
            execution_waves,
            integration_waves,
            integration_order,
            integration_depends: plan_integration_depends,
        })
    }
}

fn validate_task_basics<'a>(
    task_ids: &[&'a str],
    owned_sets: &[&BTreeSet<String>],
) -> Result<BTreeMap<&'a str, usize>, SwarmError> {
    if task_ids.is_empty() {
        return Err(SwarmError::EmptyDag);
    }

    let mut by_id = BTreeMap::new();
    let mut seen_ids_ci: BTreeSet<String> = BTreeSet::new();
    for (i, (&id, &owned_files)) in task_ids.iter().zip(owned_sets.iter()).enumerate() {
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
            return Err(SwarmError::DuplicateTask(id.to_string()));
        }
        by_id.insert(id, i);
        if owned_files.is_empty() {
            return Err(SwarmError::EmptyOwnedFiles {
                task_id: id.to_string(),
            });
        }
        let mut seen_owned_ci: BTreeSet<String> = BTreeSet::new();
        for f in owned_files {
            crate::validate_candidate_path(f).map_err(|err| SwarmError::InvalidOwnedPath {
                task_id: id.to_string(),
                path: f.clone(),
                reason: match err {
                    SwarmError::Invariant(reason) => reason,
                    other => other.to_string(),
                },
            })?;
            if !seen_owned_ci.insert(norm_ci(f)) {
                return Err(SwarmError::InvalidOwnedPath {
                    task_id: id.to_string(),
                    path: f.clone(),
                    reason: format!("duplicate case-insensitive owned path `{f}`"),
                });
            }
        }
    }
    Ok(by_id)
}

fn resolve_dep_indices(
    task_id: &str,
    deps: &[String],
    by_id: &BTreeMap<&str, usize>,
    seen: &mut BTreeSet<usize>,
    out: &mut Vec<usize>,
) -> Result<(), SwarmError> {
    for dep in deps {
        let Some(&parent) = by_id.get(dep.as_str()) else {
            return Err(SwarmError::MissingDependency {
                task_id: task_id.to_string(),
                dependency: dep.clone(),
            });
        };
        if seen.insert(parent) {
            out.push(parent);
        }
    }
    Ok(())
}

fn kahn_waves(
    task_ids: &[&str],
    by_id: &BTreeMap<&str, usize>,
    parents: &[Vec<usize>],
) -> Result<(Vec<Vec<String>>, Vec<usize>), SwarmError> {
    let mut indeg: BTreeMap<String, usize> = BTreeMap::new();
    let mut dependents: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (i, &task_id) in task_ids.iter().enumerate() {
        indeg.insert(task_id.to_string(), parents[i].len());
        for &parent in &parents[i] {
            dependents
                .entry(task_ids[parent].to_string())
                .or_default()
                .push(task_id.to_string());
        }
    }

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

    if visited_order.len() != task_ids.len() {
        let remaining: Vec<String> = indeg
            .into_iter()
            .filter(|(_, d)| *d > 0)
            .map(|(id, _)| id)
            .collect();
        return Err(SwarmError::CycleDetected { tasks: remaining });
    }

    Ok((waves, visited_order))
}

fn validate_ownership_sets(
    task_ids: &[&str],
    owned_sets: &[&BTreeSet<String>],
    order: &[usize],
    parents: &[Vec<usize>],
) -> Result<(), SwarmError> {
    // Preserve the first spelling in each task's BTreeSet for diagnostics.
    let mut owners: BTreeMap<String, Vec<(usize, &str)>> = BTreeMap::new();
    for (i, owned_files) in owned_sets.iter().enumerate() {
        for file in *owned_files {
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
                    task_a: task_ids[*i].to_owned(),
                    task_b: task_ids[j].to_owned(),
                    path: path.to_owned(),
                });
            }
        }
    }
    Ok(())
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

    fn make_dual_task(
        id: &str,
        depends: &[&str],
        integration_depends: &[&str],
        owned: &[&str],
    ) -> DualEdgeTaskSpec {
        DualEdgeTaskSpec {
            task_id: id.to_string(),
            title: format!("task {id}"),
            depends: depends.iter().map(|s| s.to_string()).collect(),
            integration_depends: integration_depends.iter().map(|s| s.to_string()).collect(),
            owned_files: owned.iter().map(|s| s.to_string()).collect(),
            budget_unit: "tokens".to_string(),
            reserve_amount: 100,
        }
    }

    #[test]
    fn dual_edge_parallel_execution_with_serialized_integration() {
        let dag = DualEdgeDag {
            tasks: vec![
                make_dual_task("t1", &[], &[], &["src/a.rs"]),
                make_dual_task("t2", &[], &["t1"], &["src/b.rs"]),
                make_dual_task("t3", &["t1"], &["t2"], &["src/c.rs"]),
            ],
        };
        let plan = dag.validate().expect("dual-edge DAG should validate");
        assert_eq!(
            plan.execution_waves,
            vec![
                vec!["t1".to_string(), "t2".to_string()],
                vec!["t3".to_string()],
            ]
        );
        assert_eq!(
            plan.integration_waves,
            vec![
                vec!["t1".to_string()],
                vec!["t2".to_string()],
                vec!["t3".to_string()],
            ]
        );
        assert_eq!(
            plan.integration_order,
            vec!["t1".to_string(), "t2".to_string(), "t3".to_string()]
        );
        assert_eq!(plan.integration_depends.get("t1"), Some(&vec![]));
        assert_eq!(
            plan.integration_depends.get("t2"),
            Some(&vec!["t1".to_string()])
        );
        assert_eq!(
            plan.integration_depends.get("t3"),
            Some(&vec!["t1".to_string(), "t2".to_string()])
        );
    }

    #[test]
    fn dual_edge_detects_cross_edge_cycle() {
        let dag = DualEdgeDag {
            tasks: vec![
                make_dual_task("a", &["b"], &[], &["src/a.rs"]),
                make_dual_task("b", &[], &["a"], &["src/b.rs"]),
            ],
        };
        assert!(matches!(
            dag.validate(),
            Err(SwarmError::CycleDetected { tasks })
                if tasks == vec!["a".to_string(), "b".to_string()]
        ));
    }

    #[test]
    fn dual_edge_rejects_missing_integration_dependency() {
        let dag = DualEdgeDag {
            tasks: vec![make_dual_task("a", &[], &["ghost"], &["src/a.rs"])],
        };
        assert!(matches!(
            dag.validate(),
            Err(SwarmError::MissingDependency { task_id, dependency })
                if task_id == "a" && dependency == "ghost"
        ));
    }

    #[test]
    fn dual_edge_rejects_ownership_conflict_ordered_only_by_integration_depends() {
        let dag = DualEdgeDag {
            tasks: vec![
                make_dual_task("a", &[], &[], &["src/shared.rs"]),
                make_dual_task("b", &[], &["a"], &["src/shared.rs"]),
            ],
        };
        assert!(matches!(
            dag.validate(),
            Err(SwarmError::OwnershipConflict { task_a, task_b, path })
                if task_a == "a" && task_b == "b" && path == "src/shared.rs"
        ));
    }

    #[test]
    fn dual_edge_allows_file_reuse_ordered_by_execution_depends() {
        let dag = DualEdgeDag {
            tasks: vec![
                make_dual_task("a", &[], &[], &["src/shared.rs"]),
                make_dual_task("b", &["a"], &[], &["src/shared.rs"]),
            ],
        };
        let plan = dag.validate().expect("execution-ordered reuse should pass");
        assert_eq!(
            plan.execution_waves,
            vec![vec!["a".to_string()], vec!["b".to_string()]]
        );
        assert_eq!(
            plan.integration_waves,
            vec![vec!["a".to_string()], vec!["b".to_string()]]
        );
    }

    #[test]
    fn dual_edge_task_spec_serde_supports_depends_alias_and_defaults() {
        let legacy_json = r#"{
            "taskId": "t2",
            "title": "legacy task",
            "dependsOn": ["t1"],
            "ownedFiles": ["src/b.rs"],
            "budgetUnit": "tokens",
            "reserveAmount": 50
        }"#;
        let legacy: DualEdgeTaskSpec =
            serde_json::from_str(legacy_json).expect("deserialize dependsOn alias");
        assert_eq!(legacy.depends, vec!["t1".to_string()]);
        assert!(legacy.integration_depends.is_empty());

        let dual_json = r#"{
            "taskId": "t3",
            "title": "dual task",
            "integrationDepends": ["t2"],
            "ownedFiles": ["src/c.rs"],
            "budgetUnit": "tokens",
            "reserveAmount": 75
        }"#;
        let dual: DualEdgeTaskSpec =
            serde_json::from_str(dual_json).expect("deserialize defaults and integrationDepends");
        assert!(dual.depends.is_empty());
        assert_eq!(dual.integration_depends, vec!["t2".to_string()]);
    }

    #[test]
    fn swarm_dag_validate_with_integration_builds_dual_edge_plan() {
        let dag = SwarmDag {
            tasks: vec![
                make_task("t1", &[], &["src/a.rs"]),
                make_task("t2", &[], &["src/b.rs"]),
            ],
        };
        let mut integration = BTreeMap::new();
        integration.insert("t2".to_string(), vec!["t1".to_string()]);

        let plan = dag
            .validate_with_integration(&integration)
            .expect("validate_with_integration should succeed");
        assert_eq!(
            plan.execution_waves,
            vec![vec!["t1".to_string(), "t2".to_string()]]
        );
        assert_eq!(
            plan.integration_waves,
            vec![vec!["t1".to_string()], vec!["t2".to_string()]]
        );
        assert_eq!(
            plan.integration_order,
            vec!["t1".to_string(), "t2".to_string()]
        );

        integration.insert("unknown".to_string(), vec!["t1".to_string()]);
        assert!(matches!(
            dag.validate_with_integration(&integration),
            Err(SwarmError::Invariant(_))
        ));
    }
}
