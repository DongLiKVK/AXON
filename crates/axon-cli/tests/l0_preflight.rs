//! Round 2 tests verifying L0 candidate diff preflight short-circuits BEFORE L1 sandboxes.

use std::fs;
use std::process::Command;

use axon_cli::pipeline::{PipelineOptions, PipelineProviderSource, run_task_pipeline};
use axon_core::VerificationStatus;
use serde_json::json;
use tempfile::TempDir;

fn make_js_repo(dir: &TempDir) -> std::path::PathBuf {
    let repo = dir.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("test")).unwrap();
    let git = |args: &[&str]| {
        let st = Command::new("git")
            .current_dir(&repo)
            .args(args)
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?} failed");
    };
    git(&["init", "-b", "main"]);
    git(&["config", "user.name", "Axon Test"]);
    git(&["config", "user.email", "axon@example.invalid"]);
    fs::write(
        repo.join("src/math.mjs"),
        "export function add(a, b) { return a - b; }\r\n",
    )
    .unwrap();
    fs::write(
        repo.join("test/math.test.mjs"),
        "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from '../src/math.mjs';\ntest('add', () => { assert.equal(add(2, 3), 5); });\n",
    )
    .unwrap();
    git(&["add", "."]);
    git(&["commit", "-m", "init"]);
    repo
}

fn write_task(dir: &TempDir) -> std::path::PathBuf {
    let path = dir.path().join("task.json");
    let spec = json!({
        "schemaVersion": 1,
        "taskId": "l0-demo",
        "title": "Fix add",
        "prompt": "Fix add(a, b)",
        "testFiles": ["test/math.test.mjs"],
        "allowFiles": ["src/math.mjs"],
        "maxAttempts": 1
    });
    fs::write(&path, serde_json::to_vec_pretty(&spec).unwrap()).unwrap();
    path
}

fn write_script(dir: &TempDir, name: &str, edits: serde_json::Value) -> std::path::PathBuf {
    let path = dir.path().join(name);
    let doc = json!({
        "schemaVersion": 1,
        "sourceKind": "mock",
        "attempts": [{
            "edits": edits,
            "actualCost": 1
        }]
    });
    fs::write(&path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    path
}

#[test]
fn l0_preflight_short_circuits_bad_candidates_before_l1_sandbox() {
    let cases = [
        (
            "out_of_scope",
            json!({"src/evil.mjs": "export const x = 1;\n"}),
        ),
        (
            "readonly_test",
            json!({"test/math.test.mjs": "export const hacked = true;\n"}),
        ),
        (
            "noop_edit",
            json!({"src/math.mjs": "export function add(a, b) { return a - b; }\n"}),
        ),
        (
            "syntax_broken_js",
            json!({"src/math.mjs": "export function add(a, b { return a + b;\n"}),
        ),
        (
            "conflict_marker",
            json!({"src/math.mjs": "<<<<<<< HEAD\nexport function add(a,b){return a+b;}\n>>>>>>> theirs\n"}),
        ),
    ];

    for (label, edits) in cases {
        let dir = TempDir::new().unwrap();
        let repo = make_js_repo(&dir);
        let task = write_task(&dir);
        let script = write_script(&dir, &format!("{label}.json"), edits);
        let db = dir.path().join(format!("{label}.db"));

        let t0 = std::time::Instant::now();
        let report = run_task_pipeline(&PipelineOptions {
            task_path: task,
            repo_dir: repo,
            db_path: db,
            provider: PipelineProviderSource::ScriptPath(script),
            idempotency_prefix: None,
            timeout_ms: 10_000,
        })
        .unwrap();
        let elapsed_ms = t0.elapsed().as_millis();

        assert!(!report.ok, "{label} should fail L0");
        assert_eq!(report.attempts.len(), 1);
        assert_eq!(
            report.attempts[0].verification_status,
            VerificationStatus::NotRun,
            "{label} must skip L1 sandbox"
        );
        assert!(
            report.attempts[0].verification.is_none(),
            "{label} must not run verifier"
        );
        let err = report.attempts[0].error.as_deref().unwrap_or("");
        assert!(
            err.contains("L0 preflight rejected"),
            "{label} expected L0 diagnostic, got: {err}"
        );
        assert!(
            elapsed_ms < 5_000,
            "{label} took too long ({elapsed_ms}ms) for L0 rejection"
        );
    }
}

#[test]
fn l0_preflight_allows_valid_js_candidate_to_pass_l1() {
    let dir = TempDir::new().unwrap();
    let repo = make_js_repo(&dir);
    let task = write_task(&dir);
    let script = write_script(
        &dir,
        "good.json",
        json!({"src/math.mjs": "export function add(a, b) { return a + b; }\n"}),
    );
    let db = dir.path().join("good.db");

    let report = run_task_pipeline(&PipelineOptions {
        task_path: task,
        repo_dir: repo,
        db_path: db,
        provider: PipelineProviderSource::ScriptPath(script),
        idempotency_prefix: None,
        timeout_ms: 15_000,
    })
    .unwrap();
    assert!(report.ok, "valid candidate failed: {:?}", report.errors);
    assert_eq!(
        report.attempts[0].verification_status,
        VerificationStatus::Passed
    );
}
