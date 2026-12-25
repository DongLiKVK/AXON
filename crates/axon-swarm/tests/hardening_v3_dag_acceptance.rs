//! Wave 1 integration tests: Dual-Edge DAG validation and acceptance receipt anti-replay.

use std::collections::{BTreeMap, BTreeSet};

use axon_swarm::acceptance::{
    AcceptanceBinding, AcceptanceReceipt, AcceptanceRegistry, AcceptanceRejection,
    resolve_tree_digest,
};
use axon_swarm::dag::{DualEdgeDag, DualEdgeTaskSpec, SwarmDag, SwarmError};
use tempfile::TempDir;

fn dual_task(id: &str, deps: &[&str], int_deps: &[&str], owned: &[&str]) -> DualEdgeTaskSpec {
    DualEdgeTaskSpec {
        task_id: id.into(),
        title: id.into(),
        depends: deps.iter().map(|s| (*s).into()).collect(),
        integration_depends: int_deps.iter().map(|s| (*s).into()).collect(),
        owned_files: owned.iter().map(|s| (*s).into()).collect(),
        budget_unit: "units".into(),
        reserve_amount: 10,
    }
}

#[test]
fn dual_edge_executes_concurrently_but_integrates_in_order() {
    let dag = DualEdgeDag {
        tasks: vec![
            dual_task("a", &[], &[], &["src/a.rs"]),
            dual_task("b", &[], &["a"], &["src/b.rs"]),
            dual_task("c", &["b"], &[], &["src/c.rs"]),
        ],
    };
    let plan = dag.validate().unwrap();
    assert_eq!(plan.execution_waves, vec![vec!["a", "b"], vec!["c"]]);
    assert_eq!(plan.integration_order, vec!["a", "b", "c"]);
}

#[test]
fn dual_edge_rejects_cross_edge_cycle() {
    let dag = DualEdgeDag {
        tasks: vec![
            dual_task("a", &["b"], &[], &["src/a.rs"]),
            dual_task("b", &[], &["a"], &["src/b.rs"]),
        ],
    };
    assert!(matches!(
        dag.validate(),
        Err(SwarmError::CycleDetected { .. })
    ));
}

#[test]
fn dual_edge_requires_disjoint_ownership_for_integration_only_siblings() {
    let dag = DualEdgeDag {
        tasks: vec![
            dual_task("a", &[], &[], &["src/shared.rs"]),
            dual_task("b", &[], &["a"], &["src/shared.rs"]),
        ],
    };
    assert!(matches!(
        dag.validate(),
        Err(SwarmError::OwnershipConflict { .. })
    ));
}

#[test]
fn swarm_dag_validate_with_integration_matches_dual_edge() {
    let dag = SwarmDag {
        tasks: vec![
            axon_swarm::DagTaskSpec {
                task_id: "t1".into(),
                title: "t1".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["a.rs".into()]),
                budget_unit: "u".into(),
                reserve_amount: 5,
            },
            axon_swarm::DagTaskSpec {
                task_id: "t2".into(),
                title: "t2".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["b.rs".into()]),
                budget_unit: "u".into(),
                reserve_amount: 5,
            },
        ],
    };
    let mut map = BTreeMap::new();
    map.insert("t2".into(), vec!["t1".into()]);
    let plan = dag.validate_with_integration(&map).unwrap();
    assert_eq!(plan.execution_waves, vec![vec!["t1", "t2"]]);
    assert_eq!(plan.integration_order, vec!["t1", "t2"]);
}

#[test]
fn acceptance_receipt_blocks_stale_tree_stale_gen_and_replay() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path();
    let run_git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(repo)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&["init", "-b", "main"]);
    run_git(&["config", "user.name", "t"]);
    run_git(&["config", "user.email", "t@example.invalid"]);
    std::fs::write(repo.join("a.txt"), "v1\n").unwrap();
    run_git(&["add", "."]);
    run_git(&["commit", "-m", "v1"]);
    let tree_v1 = resolve_tree_digest(repo, "HEAD").unwrap();

    std::fs::write(repo.join("a.txt"), "v2\n").unwrap();
    run_git(&["add", "."]);
    run_git(&["commit", "-m", "v2"]);
    let tree_v2 = resolve_tree_digest(repo, "HEAD").unwrap();
    assert_ne!(tree_v1, tree_v2);

    let mut reg = AcceptanceRegistry::new();
    let binding_v2 = AcceptanceBinding {
        run_id: "r1".into(),
        task_id: "t1".into(),
        attempt_id: "att1".into(),
        expected_tree_digest: tree_v2.clone(),
        expected_generation: 2,
    };
    let old_tree_receipt = AcceptanceReceipt {
        run_id: "r1".into(),
        task_id: "t1".into(),
        attempt_id: "att1".into(),
        candidate_tree_digest: tree_v1,
        generation: 2,
        verifier_passed: true,
        issued_at_ms: 100,
    };
    assert!(matches!(
        reg.authorize_merge(&old_tree_receipt, &binding_v2),
        Err(AcceptanceRejection::TreeDigestMismatch { .. })
    ));

    let old_gen_receipt = AcceptanceReceipt {
        candidate_tree_digest: tree_v2.clone(),
        generation: 1,
        ..old_tree_receipt.clone()
    };
    assert!(matches!(
        reg.authorize_merge(&old_gen_receipt, &binding_v2),
        Err(AcceptanceRejection::StaleGeneration { .. })
    ));

    let good = AcceptanceReceipt {
        candidate_tree_digest: tree_v2,
        generation: 2,
        ..old_tree_receipt
    };
    reg.authorize_merge(&good, &binding_v2).unwrap();
    assert!(matches!(
        reg.authorize_merge(&good, &binding_v2),
        Err(AcceptanceRejection::ReplayedReceipt { .. })
    ));
}
