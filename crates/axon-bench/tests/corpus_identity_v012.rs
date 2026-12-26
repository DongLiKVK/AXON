//! Permanent v0.1.2 tests for fixed-suite identity/order checks and explicit custom suite mode.

use std::collections::BTreeMap;
use std::fs;

use axon_bench::{
    BUILTIN_IDS_SHA256, BenchConfig, BenchSuite, BenchTask, load_custom_suite,
    load_suite_with_metadata, run_loaded_self_check,
};
use tempfile::TempDir;

fn synth_task(id: &str) -> BenchTask {
    BenchTask {
        id: id.into(),
        category: Some("unit".into()),
        difficulty: "easy".into(),
        title: id.into(),
        prompt: "set x to 1".into(),
        files: BTreeMap::from([("calc.mjs".into(), "export const x = 0;\n".into())]),
        tests: BTreeMap::from([(
            "calc.test.mjs".into(),
            "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('x is 1',()=>assert.equal(x,1));".into(),
        )]),
        reference_solution: BTreeMap::from([("calc.mjs".into(), "export const x = 1;\n".into())]),
        baseline_timestamp_ms: None,
        baseline_commit: None,
        future_commits: Vec::new(),
        experience_entries: Vec::new(),
    }
}

#[test]
fn v012_builtin_identity_verified_and_reordered_fixed_corpora_rejected() {
    let builtin = load_suite_with_metadata(BenchSuite::Builtin, None).unwrap();
    assert!(builtin.suite_identity_verified);
    assert_eq!(builtin.ordered_ids_sha256, BUILTIN_IDS_SHA256);
    assert!(builtin.source_errors.is_empty());

    // Build synthetic 100-task and 3-task files with exact counts, then verify fixed suites reject them.
    let dir = TempDir::new().unwrap();
    let base_tasks: Vec<BenchTask> = (0..100).map(|i| synth_task(&format!("t-{i:03}"))).collect();
    let multi_tasks: Vec<BenchTask> = (0..3).map(|i| synth_task(&format!("m-{i}"))).collect();
    fs::write(
        dir.path().join("base100.json"),
        serde_json::json!({ "tasks": base_tasks }).to_string(),
    )
    .unwrap();
    fs::write(
        dir.path().join("multi.json"),
        serde_json::json!({ "tasks": multi_tasks }).to_string(),
    )
    .unwrap();

    let loaded_w4 = load_suite_with_metadata(BenchSuite::W4_23, Some(dir.path())).unwrap();
    assert!(!loaded_w4.suite_identity_verified);
    assert!(!loaded_w4.source_errors.is_empty());
    let report_w4 = run_loaded_self_check(&loaded_w4, &BenchConfig::default());
    assert!(!report_w4.ok);
    assert!(!report_w4.suite_identity_verified);
    assert!(report_w4.anomalies.iter().any(|a| a.stage == "source"));

    let loaded_b100 = load_suite_with_metadata(BenchSuite::Base100, Some(dir.path())).unwrap();
    assert!(!loaded_b100.suite_identity_verified);
    assert!(!loaded_b100.source_errors.is_empty());
}

#[test]
fn v012_custom_suite_loads_explicitly_and_is_distinct_from_fixed_suites() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("my-custom.json");
    let custom_tasks = vec![synth_task("custom-ok-1")];
    fs::write(
        &path,
        serde_json::json!({ "tasks": custom_tasks }).to_string(),
    )
    .unwrap();

    let loaded = load_custom_suite(&path).unwrap();
    assert_eq!(loaded.suite, BenchSuite::Custom);
    assert!(!loaded.suite_identity_verified);
    assert!(loaded.source_errors.is_empty());
    assert!(!loaded.sources[0].identity_verified);

    let report = run_loaded_self_check(&loaded, &BenchConfig::default());
    assert!(report.ok);
    assert_eq!(report.suite, "custom");
    assert!(!report.suite_identity_verified);
    assert_eq!(report.refs_passed, 1);
}
