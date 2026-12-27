//! Security, validator, timeout, output-cap, infra-classification, and builtin suite tests.

use std::collections::BTreeMap;

use axon_bench::{
    BenchConfig, BenchSuite, BenchTask, InfraErrorKind, builtin_tasks, load_suite, run_self_check,
    run_task_variant, safe_write_files, validate_relative_path, validate_tasks,
};
use tempfile::TempDir;

#[test]
fn rejects_traversal_absolute_drive_reserved_and_test_overwrite() {
    for bad in [
        "",
        "/etc/passwd",
        "\\windows\\system32\\cmd.exe",
        "C:\\evil.mjs",
        "../escape.mjs",
        "..\\outside.mjs",
        "nested/..\\../outside.mjs",
        "src/../../escape.mjs",
        "src/./foo.mjs",
        "src//foo.mjs",
        "src/CON.mjs",
        "src/nul",
        "src/NUL.rs",
        "src/bad.mjs ",
        "src/bad.mjs.",
        "fixture.rs. ",
        "src/a:b.mjs",
        "fixture.rs:payload",
        "src/foo\0.mjs",
        "dir/",
        "tests/../tests/check.test.js",
    ] {
        assert!(
            validate_relative_path(bad).is_err(),
            "expected path `{bad}` to be rejected"
        );
    }

    assert!(validate_relative_path("src/solution.mjs").is_ok());
    assert!(validate_relative_path("test/client.test.mjs").is_ok());

    let mut task = builtin_tasks().remove(0);
    // Attempt to overwrite test file via starter files (case-insensitive on Windows).
    task.files.insert(
        "SOLUTION.TEST.MJS".into(),
        "export const hacked = true".into(),
    );
    let errs = validate_tasks(&[task]).expect_err("test overwrite must fail");
    assert!(
        errs.iter()
            .any(|e| e.reason.contains("overlaps with acceptance test"))
    );
}

#[test]
fn model_input_view_excludes_reference_and_tests() {
    let task = builtin_tasks().remove(0);
    let view = task.model_input_view();
    let json = serde_json::to_string(&view).unwrap();
    assert!(!json.contains("referenceSolution"));
    assert!(!json.contains("\"tests\""));
}

#[cfg(unix)]
#[test]
fn symlink_escape_is_rejected() {
    use std::os::unix::fs::symlink;
    let root = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    symlink(outside.path(), root.path().join("src")).unwrap();
    let files = BTreeMap::from([("src/evil.mjs".into(), "x".into())]);
    assert!(safe_write_files(root.path(), &files).is_err());
}

#[cfg(windows)]
#[test]
fn windows_symlink_or_reparse_escape_check_if_permitted() {
    let root = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let link = root.path().join("src");
    // Creating symlinks on Windows may require Developer Mode or elevation.
    if std::os::windows::fs::symlink_dir(outside.path(), &link).is_ok() {
        let files = BTreeMap::from([("src/evil.mjs".into(), "x".into())]);
        assert!(safe_write_files(root.path(), &files).is_err());
    }
}

#[test]
fn timeout_no_tests_missing_node_and_output_truncation_are_classified_properly() {
    let timeout_cfg = BenchConfig {
        timeout_ms: 400,
        max_output_bytes: 2048,
        ..BenchConfig::default()
    };
    let cfg = BenchConfig {
        timeout_ms: 5_000,
        max_output_bytes: 2048,
        ..BenchConfig::default()
    };

    // Timeout MUST be InfraError::Timeout, never expected failure.
    let code = BTreeMap::from([("src/a.mjs".into(), "export const x = 1\n".into())]);
    let infinite_test = BTreeMap::from([(
        "t.test.mjs".into(),
        "import test from 'node:test'\ntest('hang', () => { while (true) {} })\n".into(),
    )]);
    let res = run_task_variant(&code, &infinite_test, &timeout_cfg);
    assert_eq!(res.infra_error, Some(InfraErrorKind::Timeout));
    assert!(!res.passed);

    // Zero tests discovered MUST be InfraError::NoTestsDiscovered.
    let empty_test = BTreeMap::from([("t.test.mjs".into(), "export const empty = true\n".into())]);
    let res = run_task_variant(&code, &empty_test, &cfg);
    assert_eq!(res.infra_error, Some(InfraErrorKind::NoTestsDiscovered));

    // Missing node binary MUST be InfraError::NodeMissingOrSpawnFailed.
    let bad_node_cfg = BenchConfig {
        node_bin: "axon-nonexistent-node-bin-xyz".into(),
        ..cfg.clone()
    };
    let res = run_task_variant(&code, &empty_test, &bad_node_cfg);
    assert_eq!(
        res.infra_error,
        Some(InfraErrorKind::NodeMissingOrSpawnFailed)
    );

    // Adopted TAP edge case: non-zero exit inside process.on('exit') after a passing test.
    // On Node 26, node --test wraps the file exit as a failing test (# tests 2, # pass 1, # fail 1).
    let crash_after_pass = BTreeMap::from([(
        "t.test.mjs".into(),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\ntest('ok_then_exit', () => { assert.equal(1, 1) })\nprocess.on('exit', () => { process.exitCode = 1 })\n".into(),
    )]);
    let res = run_task_variant(&code, &crash_after_pass, &cfg);
    assert!(!res.passed);
    assert_eq!(res.exit_code, Some(1));
    assert!(res.tests_failed >= 1);

    // Huge stdout is bounded and flagged as truncated.
    let noisy_test = BTreeMap::from([(
        "t.test.mjs".into(),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\ntest('noisy', () => { console.log('x'.repeat(20000)); assert.equal(1, 1); })\n".into(),
    )]);
    let res = run_task_variant(
        &code,
        &noisy_test,
        &BenchConfig {
            timeout_ms: 5000,
            max_output_bytes: 2048,
            ..BenchConfig::default()
        },
    );
    assert!(res.output_truncated, "expected output_truncated=true");
    assert!(res.passed);
    assert_eq!(res.infra_error, None);
}

#[test]
fn builtin_suite_passes_3_of_3() {
    let tasks: Vec<BenchTask> = load_suite(BenchSuite::Builtin, None).unwrap();
    assert_eq!(tasks.len(), 3);
    let report = run_self_check(BenchSuite::Builtin, &tasks, &BenchConfig::default());
    assert!(report.ok, "builtin self-check failed: {report:?}");
    assert_eq!(report.starters_failed_as_expected, 3);
    assert_eq!(report.refs_passed, 3);
    assert_eq!(report.infra_errors, 0);
}

#[test]
fn p0_5_synthetic_fixtures_reject_skipped_todo_cancelled_and_module_load_failures() {
    use axon_bench::{check_single_task, run_self_check};

    let cfg = BenchConfig {
        timeout_ms: 5_000,
        ..BenchConfig::default()
    };

    let make_task = |id: &str, starter: &str, reference: &str, test: &str| BenchTask {
        id: id.into(),
        category: Some("unit".into()),
        difficulty: "easy".into(),
        title: id.into(),
        prompt: "set x to 1".into(),
        files: BTreeMap::from([("calc.mjs".into(), starter.into())]),
        tests: BTreeMap::from([("calc.test.mjs".into(), test.into())]),
        reference_solution: BTreeMap::from([("calc.mjs".into(), reference.into())]),
        baseline_timestamp_ms: None,
        baseline_commit: None,
        future_commits: Vec::new(),
        experience_entries: Vec::new(),
    };

    let base_test = "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('value',()=>assert.equal(x,1));";

    // Positive control on BenchSuite::Custom (proves no count/hash trick).
    let ok_task = make_task(
        "ordinary",
        "export const x=0;",
        "export const x=1;",
        base_test,
    );
    let ok_report = run_self_check(BenchSuite::Custom, &[ok_task], &cfg);
    assert!(
        ok_report.ok,
        "ordinary custom task must pass: {ok_report:?}"
    );

    // 1. All reference tests skipped -> InfraErrorKind::AllTestsSkipped.
    let all_skip = make_task(
        "all-skip",
        "export const x=0;",
        "export const x=1;",
        "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('value',{skip:x===1},()=>assert.equal(x,1));",
    );
    let r = check_single_task(&all_skip, &cfg);
    assert!(!r.ok && !r.ref_passed);
    assert_eq!(
        r.reference.infra_error,
        Some(InfraErrorKind::AllTestsSkipped)
    );
    assert_eq!(r.reference.tests_skipped, 1);
    assert_eq!(r.reference.tests_passed, 0);

    // 2. Partial reference skip (1 pass + 1 skip) -> rejected.
    let partial_skip = make_task(
        "partial-skip",
        "export const x=0;",
        "export const x=1;",
        "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('p',()=>assert.equal(x,1));test('s',{skip:x===1},()=>assert.equal(x,2));",
    );
    let r = check_single_task(&partial_skip, &cfg);
    assert!(!r.ok && !r.ref_passed);
    assert!(!r.reference.passed);
    assert_eq!(r.reference.tests_skipped, 1);

    // 3. Todo-only reference -> InfraErrorKind::AllTestsSkipped.
    let todo_only = make_task(
        "todo-only",
        "export const x=0;",
        "export const x=1;",
        "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('value',{todo:x===1},()=>assert.equal(x,2));",
    );
    let r = check_single_task(&todo_only, &cfg);
    assert!(!r.ok && !r.ref_passed);
    assert_eq!(
        r.reference.infra_error,
        Some(InfraErrorKind::AllTestsSkipped)
    );
    assert_eq!(r.reference.tests_todo, 1);

    // 4. Missing module import before test runs -> InfraErrorKind::ModuleLoadFailed.
    let missing_mod = make_task(
        "load-err",
        "import './fixture_missing.mjs';export const x=0;",
        "export const x=1;",
        base_test,
    );
    let r = check_single_task(&missing_mod, &cfg);
    assert!(!r.ok && !r.starter_failed_as_expected);
    assert_eq!(
        r.starter.infra_error,
        Some(InfraErrorKind::ModuleLoadFailed)
    );
    assert!(r.starter.output_excerpt.contains("ERR_MODULE_NOT_FOUND"));

    // 5. Syntax error before test runs -> InfraErrorKind::ModuleLoadFailed.
    let syntax_err = make_task(
        "syntax-err",
        "export const x = (((;",
        "export const x=1;",
        base_test,
    );
    let r = check_single_task(&syntax_err, &cfg);
    assert!(!r.ok && !r.starter_failed_as_expected);
    assert_eq!(
        r.starter.infra_error,
        Some(InfraErrorKind::ModuleLoadFailed)
    );

    // 6. Real Node 26 cancelled test ({ timeout: 20 }) -> InfraErrorKind::TestsCancelled.
    let cancelled = make_task(
        "cancelled",
        "export const x=0;",
        "export const x=1;",
        "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('hang',{timeout:20},async()=>{await new Promise(r=>setTimeout(r,200));assert.equal(x,1);});",
    );
    let r = check_single_task(&cancelled, &cfg);
    assert!(!r.ok && !r.starter_failed_as_expected && !r.ref_passed);
    assert_eq!(r.starter.infra_error, Some(InfraErrorKind::TestsCancelled));
    assert_eq!(
        r.reference.infra_error,
        Some(InfraErrorKind::TestsCancelled)
    );
    assert!(r.starter.tests_cancelled >= 1);
}

#[test]
fn p0_5_fixed_suites_enforce_task_count_and_sources() {
    use axon_bench::{load_suite_with_metadata, run_loaded_self_check};

    let tmp = TempDir::new().unwrap();
    let sample_base = serde_json::json!({
        "tasks": [{
            "id": "fixture-base",
            "category": "unit",
            "difficulty": "easy",
            "title": "fixture",
            "prompt": "set x to 1",
            "files": {"calc.mjs": "export const x = 0;"},
            "tests": {"calc.test.mjs": "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('value',()=>assert.equal(x,1));"},
            "referenceSolution": {"calc.mjs": "export const x = 1;"}
        }]
    });
    let sample_multi = serde_json::json!({
        "tasks": [{
            "id": "fixture-multi",
            "category": "multi",
            "difficulty": "easy",
            "title": "fixture multi",
            "prompt": "set x to 1",
            "files": {"calc.mjs": "export const x = 0;"},
            "tests": {"calc.test.mjs": "import test from 'node:test';import assert from 'node:assert/strict';import {x} from './calc.mjs';test('value',()=>assert.equal(x,1));"},
            "referenceSolution": {"calc.mjs": "export const x = 1;"}
        }]
    });
    std::fs::write(
        tmp.path().join("base100.json"),
        serde_json::to_string(&sample_base).unwrap(),
    )
    .unwrap();
    std::fs::write(
        tmp.path().join("multi.json"),
        serde_json::to_string(&sample_multi).unwrap(),
    )
    .unwrap();

    // base100 with only 1 valid task must fail suite count validation.
    let loaded_b = load_suite_with_metadata(BenchSuite::Base100, Some(tmp.path())).unwrap();
    let rep_b = run_loaded_self_check(&loaded_b, &BenchConfig::default());
    assert!(!rep_b.ok);
    assert!(
        rep_b
            .anomalies
            .iter()
            .any(|a| a.reason.contains("100") && a.reason.contains('1'))
    );

    // w4_23 with short sources must fail source & count validation.
    let loaded_w = load_suite_with_metadata(BenchSuite::W4_23, Some(tmp.path())).unwrap();
    let rep_w = run_loaded_self_check(&loaded_w, &BenchConfig::default());
    assert!(!rep_w.ok);
    assert!(rep_w.anomalies.iter().any(|a| a.stage == "source"));
    assert!(rep_w.anomalies.iter().any(|a| a.stage == "suite"));
}
