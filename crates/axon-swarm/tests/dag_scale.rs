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
            "diamond" if i == 1 || i == 2 => vec![0],
            "diamond" if i == 3 => vec![1, 2],
            "out" if i > 0 => vec![0],
            "in" if i == n - 1 => (0..i).collect(),
            "sparse" if i > 0 && seed & 3 != 0 => vec![(seed >> 8) as usize % i],
            "cross" if i == 2 => vec![1],
            _ => vec![],
        };
        let path = match shape {
            "hot" => "src/hot.rs".to_string(),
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

#[test]
#[ignore = "manual same-input timing, run with --ignored --nocapture"]
fn validation_timings() {
    for n in [8, 32, 128, 512] {
        for shape in ["sparse", "hot"] {
            let dag = graph(n, shape);
            let expected = dag.validate().unwrap();
            let mut samples = Vec::new();
            for _ in 0..7 {
                let start = Instant::now();
                let waves = std::hint::black_box(&dag).validate().unwrap();
                samples.push(start.elapsed().as_nanos());
                assert_eq!(waves, expected);
            }
            samples.sort_unstable();
            println!(
                "{shape} n={n} median_ns={} max_ns={} samples_ns={samples:?}",
                samples[3], samples[6]
            );
        }
    }
}
