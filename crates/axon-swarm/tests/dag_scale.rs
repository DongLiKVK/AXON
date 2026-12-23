//! Differential checks against the original input-ordered, pairwise ownership rule.
use std::collections::BTreeSet;
use std::time::Instant;

use axon_swarm::{DagTaskSpec, SwarmDag, SwarmError};

fn graph(n: usize, shape: &str) -> SwarmDag {
    let mut seed = 0x5eed_u32;
    let mut tasks = Vec::new();
    for i in 0..n {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        let deps = match shape {
            "chain" | "hot" if i > 0 => vec![i - 1],
            "diamond" if n >= 4 && i > 0 && i < n - 1 => vec![0],
            "diamond" if n >= 4 && i == n - 1 => (1..n - 1).collect(),
            "diamond" if i == 1 || i == 2 => vec![0],
            "diamond" if i == 3 => vec![1, 2],
            "hot_conflict" if n >= 3 && i > 0 && i < n - 1 => vec![i - 1],
            "hot_conflict" if n >= 3 && i == n - 1 => vec![0],
            "cycle_tail" if n >= 2 && i == 0 => vec![n - 1],
            "cycle_tail" if n >= 2 && i > 0 => vec![i - 1],
            "out" if i > 0 => vec![0],
            "in" if i == n - 1 => (0..i).collect(),
            "sparse" if i > 0 && seed & 3 != 0 => vec![(seed >> 8) as usize % i],
            "cross" if i == 2 => vec![1],
            _ => vec![],
        };
        let path = match shape {
            "hot" => "src/hot.rs".to_string(),
            "hot_conflict" if n >= 3 && i == n - 1 => "SRC/HOT.RS".to_string(),
            "hot_conflict" if n >= 3 => "src/hot.rs".to_string(),
            "cross" if i == 2 => "SRC/F0.RS".to_string(),
            _ => format!("src/f{i}.rs"),
        };
        tasks.push(DagTaskSpec {
            task_id: format!("t{i}"),
            title: String::new(),
            depends_on: deps.into_iter().map(|d| format!("t{d}")).collect(),
            owned_files: BTreeSet::from([path]),
            budget_unit: "units".into(),
            reserve_amount: 1,
        });
    }
    SwarmDag { tasks }
}

type Verdict = Result<Vec<Vec<String>>, SwarmError>;

// For small graphs with valid task declarations only. Peel ready nodes by scanning
// the remaining tasks and compute reachability independently by matrix closure.
fn pairwise(dag: &SwarmDag) -> Verdict {
    let tasks = &dag.tasks;
    let n = tasks.len();
    let mut reaches = vec![vec![false; n]; n];
    for (i, t) in tasks.iter().enumerate() {
        for dep in &t.depends_on {
            let Some(j) = tasks.iter().position(|other| &other.task_id == dep) else {
                return Err(SwarmError::MissingDependency {
                    task_id: t.task_id.clone(),
                    dependency: dep.clone(),
                });
            };
            reaches[i][j] = true;
        }
    }
    let mut done = BTreeSet::new();
    let mut waves = Vec::new();
    while done.len() < n {
        let remaining = || tasks.iter().filter(|t| !done.contains(&t.task_id));
        let mut wave: Vec<_> = remaining()
            .filter(|t| t.depends_on.iter().all(|dep| done.contains(dep)))
            .map(|t| t.task_id.clone())
            .collect();
        if wave.is_empty() {
            let mut tasks: Vec<_> = remaining().map(|t| t.task_id.clone()).collect();
            tasks.sort();
            return Err(SwarmError::CycleDetected { tasks });
        }
        wave.sort();
        done.extend(wave.iter().cloned());
        waves.push(wave);
    }
    for k in 0..n {
        let row_k = reaches[k].clone();
        for row_i in &mut reaches {
            if row_i[k] {
                for (cell, &rk) in row_i.iter_mut().zip(&row_k) {
                    *cell |= rk;
                }
            }
        }
    }
    let key = |f: &str| f.replace('\\', "/").to_ascii_lowercase();
    for (i, a) in tasks.iter().enumerate() {
        for (j, b) in tasks.iter().enumerate().skip(i + 1) {
            if reaches[i][j] || reaches[j][i] {
                continue;
            }
            for path in &b.owned_files {
                if a.owned_files.iter().any(|p| key(p) == key(path)) {
                    return Err(SwarmError::OwnershipConflict {
                        task_a: a.task_id.clone(),
                        task_b: b.task_id.clone(),
                        path: path.clone(),
                    });
                }
            }
        }
    }
    Ok(waves)
}

fn check(dag: &SwarmDag, expected: Verdict) {
    let expected = format!("{expected:?}");
    for _ in 0..3 {
        assert_eq!(format!("{:?}", dag.validate()), expected, "{dag:?}");
    }
}

#[test]
fn unordered_cross_wave_writers_must_conflict() {
    let dag = graph(3, "cross");
    for _ in 0..3 {
        assert!(
            matches!(dag.validate(),
            Err(SwarmError::OwnershipConflict { task_a, task_b, path })
            if task_a == "t0" && task_b == "t2" && path == "SRC/F0.RS"),
            "unordered cross-wave ownership must be rejected"
        );
    }
}

#[test]
fn seeded_graphs_match_pairwise() {
    for (shape, n) in [
        ("chain", 12),
        ("diamond", 4),
        ("out", 12),
        ("in", 12),
        ("sparse", 32),
        ("hot", 12),
        ("cross", 3),
    ] {
        let mut dag = graph(n, shape);
        for i in [0, n - 1, 1, 2] {
            check(&dag, pairwise(&dag));
            dag.tasks[i].owned_files.insert("shared".into());
        }
        dag.tasks.reverse();
        check(&dag, pairwise(&dag));
    }
}

#[test]
fn enumerate_edges_and_owners() {
    // All 64 directed edge sets on three nodes (including cycles), and all
    // forward edge sets on four nodes, with every subset sharing a file.
    for n in [3, 4] {
        let mut accepted = 0;
        let mut conflicts = 0;
        let mut cycles = 0;
        for edges in 0..64 {
            for owners in 0..(1 << n) {
                let mut dag = graph(n, "none");
                let mut bit = 1;
                for (i, t) in dag.tasks.iter_mut().enumerate() {
                    for j in 0..n {
                        if i == j || (n == 4 && j > i) {
                            continue;
                        }
                        if edges & bit != 0 {
                            t.depends_on.push(format!("t{j}"));
                        }
                        bit <<= 1;
                    }
                    if owners & (1 << i) != 0 {
                        t.owned_files.insert("shared".into());
                    }
                }
                if edges % 2 == 0 {
                    dag.tasks.reverse();
                }
                let expected = pairwise(&dag);
                match &expected {
                    Ok(_) => accepted += 1,
                    Err(SwarmError::OwnershipConflict { .. }) => conflicts += 1,
                    Err(SwarmError::CycleDetected { .. }) => cycles += 1,
                    other => panic!("{other:?}"),
                }
                check(&dag, expected);
            }
        }
        println!("n={n} accepted={accepted} conflicts={conflicts} cycles={cycles}");
        assert!(accepted > 0 && conflicts > 0);
    }
}

#[test]
fn declaration_errors_and_duplicate_edges() {
    check(&graph(0, "none"), Err(SwarmError::EmptyDag));
    let mut dag = graph(3, "hot");
    dag.tasks[2].depends_on.push("t1".into());
    check(&dag, pairwise(&dag));
    dag.tasks[0].depends_on.push("t0".into());
    check(&dag, pairwise(&dag));
    dag.tasks[2].depends_on.push("absent".into());
    check(&dag, pairwise(&dag));
    dag.tasks[2].task_id = "t0".into();
    check(&dag, Err(SwarmError::DuplicateTask("t0".into())));
    dag.tasks[0].owned_files.clear();
    check(
        &dag,
        Err(SwarmError::EmptyOwnedFiles {
            task_id: "t0".into(),
        }),
    );
    dag.tasks[0].owned_files.insert("../outside".into());
    for _ in 0..3 {
        assert!(
            matches!(dag.validate(),Err(SwarmError::InvalidOwnedPath {task_id,path,..})
            if task_id == "t0" && path == "../outside")
        );
    }
}

#[test]
fn first_input_pair_then_original_path_wins() {
    let mut dag = graph(4, "none");
    for (t, files) in dag.tasks.iter_mut().zip([
        &["b", "Z"][..],
        &["A", "c"][..],
        &["a", "c", "Z"][..],
        &["B", "z"][..],
    ]) {
        t.owned_files = files.iter().map(|s| (*s).to_string()).collect();
    }
    check(&dag, pairwise(&dag));
    dag.tasks[2].depends_on.push("t0".into());
    check(&dag, pairwise(&dag));
    dag.tasks[0].depends_on.push("t3".into());
    check(&dag, pairwise(&dag));
}

#[test]
fn large_shared_chain_then_unordered_tail() {
    let mut dag = graph(132, "hot");
    dag.tasks.reverse();
    check(&dag, pairwise(&dag));
    dag.tasks.reverse();
    dag.tasks[131].depends_on = vec!["t129".into()];
    check(&dag, pairwise(&dag));
}

// Independent BFS-based reachability oracle completely separate from `dag.rs` bitsets.
fn bfs_oracle(dag: &SwarmDag) -> Verdict {
    use std::collections::{BTreeMap, VecDeque};

    let tasks = &dag.tasks;
    let n = tasks.len();
    if n == 0 {
        return Err(SwarmError::EmptyDag);
    }
    let mut id_to_idx: BTreeMap<&str, usize> = BTreeMap::new();
    let mut seen_ci = BTreeSet::new();
    for (i, t) in tasks.iter().enumerate() {
        let ci = t.task_id.replace('\\', "/").to_ascii_lowercase();
        if !seen_ci.insert(ci) {
            return Err(SwarmError::DuplicateTask(t.task_id.clone()));
        }
        if t.owned_files.is_empty() {
            return Err(SwarmError::EmptyOwnedFiles {
                task_id: t.task_id.clone(),
            });
        }
        id_to_idx.insert(t.task_id.as_str(), i);
    }

    let mut parents = vec![Vec::new(); n];
    let mut children = vec![Vec::new(); n];
    let mut indeg = vec![0usize; n];
    for (i, t) in tasks.iter().enumerate() {
        let mut dedup = BTreeSet::new();
        for dep in &t.depends_on {
            let Some(&p) = id_to_idx.get(dep.as_str()) else {
                return Err(SwarmError::MissingDependency {
                    task_id: t.task_id.clone(),
                    dependency: dep.clone(),
                });
            };
            if dedup.insert(p) {
                parents[i].push(p);
                children[p].push(i);
                indeg[i] += 1;
            }
        }
    }

    let mut waves = Vec::new();
    let mut visited = 0usize;
    let mut ready: Vec<usize> = (0..n).filter(|&i| indeg[i] == 0).collect();
    while !ready.is_empty() {
        let mut wave_ids: Vec<(String, usize)> = ready
            .drain(..)
            .map(|i| (tasks[i].task_id.clone(), i))
            .collect();
        wave_ids.sort_by(|a, b| a.0.cmp(&b.0));
        let mut wave = Vec::with_capacity(wave_ids.len());
        let mut next = Vec::new();
        for (id, u) in wave_ids {
            visited += 1;
            wave.push(id);
            for &v in &children[u] {
                indeg[v] -= 1;
                if indeg[v] == 0 {
                    next.push(v);
                }
            }
        }
        waves.push(wave);
        ready.extend(next);
    }
    if visited != n {
        let mut rem: Vec<String> = (0..n)
            .filter(|&i| indeg[i] > 0)
            .map(|i| tasks[i].task_id.clone())
            .collect();
        rem.sort();
        return Err(SwarmError::CycleDetected { tasks: rem });
    }

    let key = |f: &str| f.replace('\\', "/").to_ascii_lowercase();
    let mut file_owners: BTreeMap<String, Vec<(usize, &str)>> = BTreeMap::new();
    for (i, t) in tasks.iter().enumerate() {
        for f in &t.owned_files {
            file_owners.entry(key(f)).or_default().push((i, f.as_str()));
        }
    }
    // Check shared-file candidates only, finding the exact earliest (i, j, raw_path) conflict.
    let mut best_conflict: Option<(usize, usize, String)> = None;
    let is_ancestor = |anc: usize, node: usize| -> bool {
        let mut seen = vec![false; n];
        let mut q = VecDeque::new();
        seen[node] = true;
        q.push_back(node);
        while let Some(cur) = q.pop_front() {
            for &p in &parents[cur] {
                if p == anc {
                    return true;
                }
                if !seen[p] {
                    seen[p] = true;
                    q.push_back(p);
                }
            }
        }
        false
    };
    for owners in file_owners.values() {
        if owners.len() < 2 {
            continue;
        }
        for pos_a in 0..owners.len() {
            let (i, _) = owners[pos_a];
            for &(j, raw_b) in &owners[pos_a + 1..] {
                if i == j {
                    continue;
                }
                if best_conflict
                    .as_ref()
                    .is_some_and(|&(bi, bj, _)| (i, j) > (bi, bj))
                {
                    break;
                }
                if is_ancestor(i, j) || is_ancestor(j, i) {
                    continue;
                }
                let cand = (i, j, raw_b.to_string());
                if best_conflict.as_ref().is_none_or(|b| cand < *b) {
                    best_conflict = Some(cand);
                }
            }
        }
    }
    if let Some((i, j, path)) = best_conflict {
        return Err(SwarmError::OwnershipConflict {
            task_a: tasks[i].task_id.clone(),
            task_b: tasks[j].task_id.clone(),
            path,
        });
    }
    Ok(waves)
}

fn digest_dag_summary(shape: &str, n: usize, dag: &SwarmDag) -> String {
    use std::fmt::Write as _;
    let mut s = String::new();
    let _ = write!(&mut s, "{shape}:{n}:");
    for t in &dag.tasks {
        let _ = write!(&mut s, "{}[", t.task_id);
        for d in &t.depends_on {
            let _ = write!(&mut s, "{d},");
        }
        s.push('|');
        for f in &t.owned_files {
            let _ = write!(&mut s, "{f},");
        }
        s.push(']');
    }
    axon_core::sha256_hex(s.as_bytes())
}

#[test]
fn fixed_scale_topologies_8_32_128_512_match_reference_oracle() {
    let shapes = [
        "chain",
        "out",
        "diamond",
        "hot",
        "hot_conflict",
        "sparse",
        "cycle_tail",
    ];
    for n in [8usize, 32, 128, 512] {
        for shape in shapes {
            let mut dag = graph(n, shape);
            let digest = digest_dag_summary(shape, n, &dag);
            let expected_bfs = bfs_oracle(&dag);
            if n <= 128 {
                let expected_pw = pairwise(&dag);
                assert_eq!(
                    format!("{expected_bfs:?}"),
                    format!("{expected_pw:?}"),
                    "oracle mismatch shape={shape} n={n}"
                );
            }
            let actual = dag.validate();
            assert_eq!(
                format!("{actual:?}"),
                format!("{expected_bfs:?}"),
                "validate mismatch shape={shape} n={n} sha={digest}"
            );
            match shape {
                "hot_conflict" => {
                    assert!(matches!(actual, Err(SwarmError::OwnershipConflict { .. })))
                }
                "cycle_tail" => assert!(matches!(actual, Err(SwarmError::CycleDetected { .. }))),
                "chain" | "hot" => {
                    let waves = actual.unwrap();
                    assert_eq!(waves.len(), n);
                }
                "out" => {
                    let waves = actual.unwrap();
                    assert_eq!(waves.len(), 2);
                    assert_eq!(waves[0].len(), 1);
                    assert_eq!(waves[1].len(), n - 1);
                }
                "diamond" => {
                    let waves = actual.unwrap();
                    assert_eq!(waves.len(), 3);
                    assert_eq!(waves[0].len(), 1);
                    assert_eq!(waves[1].len(), n - 2);
                    assert_eq!(waves[2].len(), 1);
                }
                _ => {
                    assert!(actual.is_ok(), "sparse should be acyclic: {actual:?}");
                }
            }
            println!(
                "oracle_ok shape={shape} n={n} reversed=false sha12={}",
                &digest[..12]
            );

            // Reversed input order must still match the independent oracle identically.
            dag.tasks.reverse();
            let rev_expected = bfs_oracle(&dag);
            if n <= 128 {
                let rev_pw = pairwise(&dag);
                assert_eq!(
                    format!("{rev_expected:?}"),
                    format!("{rev_pw:?}"),
                    "reversed oracle mismatch shape={shape} n={n}"
                );
            }
            assert_eq!(
                format!("{:?}", dag.validate()),
                format!("{rev_expected:?}"),
                "reversed validate mismatch shape={shape} n={n}"
            );
        }
    }
}

#[test]
fn validation_covers_duplicate_ids_case_paths_reuse_and_unordered_conflicts() {
    let task = |id: &str, deps: &[&str], files: &[&str]| DagTaskSpec {
        task_id: id.into(),
        title: String::new(),
        depends_on: deps.iter().map(|s| (*s).to_string()).collect(),
        owned_files: files.iter().map(|s| (*s).to_string()).collect(),
        budget_unit: "units".into(),
        reserve_amount: 1,
    };

    // 1. Exact and case-insensitive duplicate IDs.
    let dup_exact = SwarmDag {
        tasks: vec![
            task("t1", &[], &["src/a.rs"]),
            task("t1", &[], &["src/b.rs"]),
        ],
    };
    assert!(matches!(dup_exact.validate(), Err(SwarmError::DuplicateTask(id)) if id == "t1"));

    let dup_ci = SwarmDag {
        tasks: vec![
            task("Task-A", &[], &["src/a.rs"]),
            task("task-a", &[], &["src/b.rs"]),
        ],
    };
    assert!(matches!(dup_ci.validate(), Err(SwarmError::DuplicateTask(id)) if id == "task-a"));

    // 2. Same-task duplicate case-insensitive path and cross-task case-insensitive conflict.
    let dup_same_task_path = SwarmDag {
        tasks: vec![task("t1", &[], &["src/Hot.rs", "SRC/hot.rs"])],
    };
    assert!(matches!(
        dup_same_task_path.validate(),
        Err(SwarmError::InvalidOwnedPath { task_id, .. }) if task_id == "t1"
    ));

    let same_wave_ci = SwarmDag {
        tasks: vec![
            task("t1", &[], &["src/Hot.rs"]),
            task("t2", &[], &["SRC/hot.rs"]),
        ],
    };
    assert!(matches!(
        same_wave_ci.validate(),
        Err(SwarmError::OwnershipConflict { task_a, task_b, path })
            if task_a == "t1" && task_b == "t2" && path == "SRC/hot.rs"
    ));

    // 3. Dependency-ordered reuse with mixed case succeeds.
    let ordered_reuse_ci = SwarmDag {
        tasks: vec![
            task("t0", &[], &["src/Shared.rs"]),
            task("t1", &["t0"], &["SRC/shared.rs"]),
            task("t2", &["t1"], &["src/shared.RS"]),
        ],
    };
    assert_eq!(
        ordered_reuse_ci.validate().unwrap(),
        vec![vec!["t0"], vec!["t1"], vec!["t2"]]
    );

    // 4. Cross-wave unordered write conflict (siblings sharing common ancestor are NOT ordered).
    let cross_wave = SwarmDag {
        tasks: vec![
            task("root", &[], &["src/root.rs"]),
            task("left", &["root"], &["src/shared.rs"]),
            task("right", &["root"], &["src/other.rs"]),
            task("right2", &["right"], &["SRC/SHARED.RS"]),
        ],
    };
    assert!(matches!(
        cross_wave.validate(),
        Err(SwarmError::OwnershipConflict { task_a, task_b, path })
            if task_a == "left" && task_b == "right2" && path == "SRC/SHARED.RS"
    ));

    // 5. Cycles: self-loop, 2-cycle, 5-node cycle.
    let self_loop = SwarmDag {
        tasks: vec![task("s", &["s"], &["src/s.rs"])],
    };
    assert!(matches!(
        self_loop.validate(),
        Err(SwarmError::CycleDetected { .. })
    ));

    let two_cycle = SwarmDag {
        tasks: vec![
            task("a", &["b"], &["src/a.rs"]),
            task("b", &["a"], &["src/b.rs"]),
        ],
    };
    assert!(matches!(
        two_cycle.validate(),
        Err(SwarmError::CycleDetected { .. })
    ));

    let five_cycle = graph(5, "cycle_tail");
    assert!(
        matches!(five_cycle.validate(), Err(SwarmError::CycleDetected { tasks }) if tasks.len() == 5)
    );

    // 6. Observation only (not changed in Round 1): `dag.rs` groups by exact `norm_ci`, not parent/child prefix.
    let prefix_dag = SwarmDag {
        tasks: vec![
            task("dir_owner", &[], &["src/dir"]),
            task("file_owner", &[], &["src/dir/a.rs"]),
        ],
    };
    let prefix_res = prefix_dag.validate();
    println!("OBSERVATION parent_child_prefix_validate={prefix_res:?}");
}

#[test]
fn fixed_upstream_failure_8_node_diamond_skips_downstream_deterministically() {
    use axon_bench::{BenchConfig, RunOutcome};
    use axon_core::{DeliveryStatus, MergeStatus};
    use axon_store::SqliteStore;
    use axon_swarm::{DagWorkerStatus, SwarmControl, WorkerSpec, run_controlled_dag};
    use std::fs;
    use std::path::Path;
    use std::process::Command;
    use tempfile::TempDir;

    struct FailBranch3;
    impl SwarmControl for FailBranch3 {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(4)
        }
        fn verify(
            &self,
            stage: &str,
            _repo: &Path,
            _tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            if stage == "t3" {
                Ok(RunOutcome {
                    passed: false,
                    exit_code: Some(1),
                    tests_run: 1,
                    tests_passed: 0,
                    tests_failed: 1,
                    ..RunOutcome::default()
                })
            } else {
                Ok(RunOutcome {
                    passed: true,
                    exit_code: Some(0),
                    tests_run: 1,
                    tests_passed: 1,
                    tests_failed: 0,
                    ..RunOutcome::default()
                })
            }
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    git(&["init", "-b", "main"]);
    git(&["config", "user.name", "C-Line Test"]);
    git(&["config", "user.email", "cline@example.invalid"]);
    git(&["config", "core.autocrlf", "false"]);
    fs::write(repo.join("src/base.txt"), "base\n").unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-m", "init"]);

    let dag = graph(8, "diamond");
    let workers: Vec<WorkerSpec> = dag
        .tasks
        .into_iter()
        .map(|task| {
            let f = task.owned_files.iter().next().unwrap().clone();
            let id = task.task_id.clone();
            WorkerSpec {
                task: DagTaskSpec {
                    reserve_amount: 10,
                    ..task
                },
                edits: vec![(f, format!("content from {id}\n"))],
                unit_tests: vec!["test/dummy.test.mjs".into()],
                actual_cost: 3,
            }
        })
        .collect();

    let db = tmp.path().join("diamond8.db");
    let rep = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        200,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &FailBranch3,
    )
    .unwrap();

    assert!(!rep.ok);
    assert!(rep.replay_ok);
    assert_eq!(rep.waves.len(), 3);
    assert_eq!(rep.waves[0].workers[0].status, DagWorkerStatus::Delivered);
    assert_eq!(
        rep.waves[0].workers[0].delivery_status,
        DeliveryStatus::Delivered
    );
    // Wave 1 has 6 branches (t1..t6); t3 fails pre-merge so peer merges are rolled back atomically.
    let w1_t3 = rep.waves[1]
        .workers
        .iter()
        .find(|w| w.task_id == "t3")
        .unwrap();
    assert_eq!(w1_t3.status, DagWorkerStatus::Failed);
    assert_eq!(w1_t3.merge_status, MergeStatus::NotApplicable);
    // Wave 2 join node (t7) depends on t1..t6, so it must be skipped.
    assert_eq!(rep.waves[2].workers.len(), 1);
    assert_eq!(rep.waves[2].workers[0].task_id, "t7");
    assert_eq!(
        rep.waves[2].workers[0].status,
        DagWorkerStatus::SkippedUpstreamFailed
    );
    assert_eq!(rep.waves[2].workers[0].settled, 0);
    // Ledger conservation: 1 wave-0 + 6 wave-1 workers executed and settled (7 * 3 = 21), wave-2 skipped.
    assert_eq!(rep.settled_budget, 21);
    assert_eq!(rep.reserved_budget, 0);
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&rep.run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok);
}

#[test]
#[ignore = "manual same-input timing, run with --ignored --nocapture"]
fn validation_timings() {
    for n in [8, 32, 128, 512] {
        for shape in ["chain", "out", "diamond", "sparse", "hot", "hot_conflict"] {
            let dag = graph(n, shape);
            let digest = digest_dag_summary(shape, n, &dag);
            let expected = dag.validate();
            let (outcome, waves) = match &expected {
                Ok(w) => ("ok", w.len()),
                Err(SwarmError::OwnershipConflict { .. }) => ("conflict", 0),
                Err(other) => panic!("unexpected err for {shape} n={n}: {other:?}"),
            };
            let mut samples = Vec::new();
            for _ in 0..7 {
                let start = Instant::now();
                let res = std::hint::black_box(&dag).validate();
                samples.push(start.elapsed().as_nanos());
                assert_eq!(format!("{res:?}"), format!("{expected:?}"));
            }
            samples.sort_unstable();
            println!(
                "{shape} n={n} outcome={outcome} waves={waves} sha12={} median_ns={} p95_ns={} max_ns={} samples_ns={samples:?}",
                &digest[..12],
                samples[3],
                samples[6],
                samples[6]
            );
        }
    }
}
