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
    let cfg = BenchConfig {
        timeout_ms: 400,
        max_output_bytes: 2048,
        ..BenchConfig::default()
    };

    // Timeout MUST be InfraError::Timeout, never expected failure.
    let code = BTreeMap::from([("src/a.mjs".into(), "export const x = 1\n".into())]);
    let infinite_test = BTreeMap::from([(
        "t.test.mjs".into(),
        "import test from 'node:test'\ntest('hang', () => { while (true) {} })\n".into(),
    )]);
    let res = run_task_variant(&code, &infinite_test, &cfg);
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
