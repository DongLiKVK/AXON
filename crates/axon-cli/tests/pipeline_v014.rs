//! Integration tests for `axon run` offline task execution pipeline (`v0.1.4`).

use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::thread;

use axon_cli::git_ops::{commit_all, git, head_commit, init_temp_git_repo};
use axon_cli::pipeline::{PipelineOptions, PipelineProviderSource, run_task_pipeline_with_hook};
use axon_core::{DeliveryStatus, MergeStatus};
use serde_json::json;
use tempfile::TempDir;

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

fn init_single_file_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    init_temp_git_repo(dir).unwrap();
    fs::write(
        dir.join("src/math.mjs"),
        "export function mul(a, b) { return a + b; }\n",
    )
    .unwrap();
    fs::write(
        dir.join("test/math.test.mjs"),
        "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { mul } from '../src/math.mjs';\ntest('mul', () => { assert.equal(mul(3, 4), 12); assert.equal(mul(-2, 5), -10); });\n",
    )
    .unwrap();
    commit_all(dir, "init math repo").unwrap()
}

fn init_multi_file_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    init_temp_git_repo(dir).unwrap();
    fs::write(
        dir.join("src/a.mjs"),
        "export function inc(x) { return x; }\n",
    )
    .unwrap();
    fs::write(
        dir.join("src/b.mjs"),
        "import { inc } from './a.mjs';\nexport function incTwice(x) { return inc(x); }\n",
    )
    .unwrap();
    fs::write(
        dir.join("test/multi.test.mjs"),
        "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { incTwice } from '../src/b.mjs';\ntest('incTwice', () => { assert.equal(incTwice(5), 7); });\n",
    )
    .unwrap();
    commit_all(dir, "init multi repo").unwrap()
}

#[test]
fn v014_single_file_retry_delivers_and_replays_readonly() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    init_single_file_repo(&repo);
    let db = tmp.path().join("run.db");
    let task_path = tmp.path().join("task.json");
    let script_path = tmp.path().join("script.json");

    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "mul-fix",
            "title": "Fix mul helper",
            "prompt": "Fix multiplication",
            "testFiles": ["test/math.test.mjs"],
            "allowFiles": ["src/math.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 3,
            "model": "mock-scripted"
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [
                {
                    "edits": { "src/math.mjs": "export function mul(a, b) { return a - b; }\n" },
                    "summary": "wrong attempt 1",
                    "actualCost": 10
                },
                {
                    "edits": { "src/math.mjs": "export function mul(a, b) { return a * b; }\n" },
                    "summary": "fixed attempt 2",
                    "actualCost": 15
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let out = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script_path.to_str().unwrap(),
            "--idempotency-prefix",
            "idem-mul",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["ok"], true);
    assert_eq!(report["deliveryStatus"], "delivered");
    assert_eq!(report["merge"]["status"], "applied");
    assert_eq!(report["attempts"].as_array().unwrap().len(), 2);
    assert_eq!(report["settlement"]["settled"], 25);
    assert_eq!(report["settlement"]["available"], 75);
    assert_eq!(report["settlement"]["costKnown"], false);
    assert_eq!(report["replay"]["ok"], true);
    assert!(report["taskSpecHash"].as_str().unwrap().len() == 64);
    assert!(report["providerScriptHash"].as_str().unwrap().len() == 64);

    // Cross-process read-only replay must match.
    let run_id = report["runId"].as_str().unwrap();
    let replay_out = Command::new(axon_bin())
        .args([
            "replay",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            run_id,
            "--json",
        ])
        .output()
        .unwrap();
    assert!(replay_out.status.success());
    let rv: serde_json::Value = serde_json::from_slice(&replay_out.stdout).unwrap();
    assert_eq!(rv["ok"], true);
    assert_eq!(rv["statesMatch"], true);
    assert_eq!(rv["dbTablesMatch"], true);

    // Re-running with the same idempotency prefix and same spec replays cleanly without double-charge.
    let again = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script_path.to_str().unwrap(),
            "--idempotency-prefix",
            "idem-mul",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(again.status.success());
    let again_json: serde_json::Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(again_json["replayedIdempotently"], true);
    assert_eq!(again_json["settlement"]["settled"], 25);

    // Mismatched task spec under the same idempotency prefix must be rejected.
    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "mul-fix",
            "title": "TAMPERED title",
            "prompt": "Fix multiplication",
            "testFiles": ["test/math.test.mjs"],
            "allowFiles": ["src/math.mjs"]
        }))
        .unwrap(),
    )
    .unwrap();
    let mismatch = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script_path.to_str().unwrap(),
            "--idempotency-prefix",
            "idem-mul",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!mismatch.status.success());
}

#[test]
fn v014_multi_file_delivery_and_loopback_http_provider() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    init_multi_file_repo(&repo);
    let db = tmp.path().join("multi.db");
    let task_path = tmp.path().join("task.json");

    fs::write(
        &task_path,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "multi-inc",
            "title": "Fix multi-file incTwice",
            "prompt": "Fix src/a.mjs and src/b.mjs",
            "testFiles": ["test/multi.test.mjs"],
            "allowFiles": ["src/a.mjs", "src/b.mjs"]
        }))
        .unwrap(),
    )
    .unwrap();

    let payload = serde_json::to_string(&json!({
        "edits": {
            "src/a.mjs": "export function inc(x) { return x + 1; }\n",
            "src/b.mjs": "import { inc } from './a.mjs';\nexport function incTwice(x) { return inc(inc(x)); }\n"
        },
        "summary": "multi-file fix",
        "actualCost": 18
    }))
    .unwrap();
    let body = serde_json::to_string(&json!({
        "id": "chatcmpl-local-1",
        "model": "mock-loopback",
        "choices": [{ "message": { "role": "assistant", "content": payload }, "finish_reason": "stop" }],
        "usage": {
            "prompt_tokens": 10,
            "completion_tokens": 8,
            "total_tokens": 18,
            "cost_unit": "offline_logical_units",
            "cost_amount": 18
        }
    }))
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut req_buf = [0u8; 4096];
        let _ = stream.read(&mut req_buf);
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(resp.as_bytes()).unwrap();
    });

    let out = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-url",
            &format!("http://{addr}"),
            "--json",
        ])
        .output()
        .unwrap();
    server.join().unwrap();

    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["ok"], true);
    assert_eq!(report["deliveryStatus"], "delivered");
    assert_eq!(report["settlement"]["settled"], 18);
    assert_eq!(report["settlement"]["costKnown"], false);
}

#[test]
fn v014_refuses_test_overwrite_traversal_exhausted_retries_and_ambiguous_settlement() {
    let tmp = TempDir::new().unwrap();

    // 1. Overwriting read-only test file
    let repo1 = tmp.path().join("r1");
    let base1 = init_single_file_repo(&repo1);
    let task1 = tmp.path().join("t1.json");
    let script1 = tmp.path().join("s1.json");
    fs::write(
        &task1,
        serde_json::to_string(&json!({
            "taskId": "ow-test", "title": "t", "prompt": "p", "testFiles": ["test/math.test.mjs"]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script1,
        serde_json::to_string(&json!({
            "attempts": [{ "edits": { "test/math.test.mjs": "import test from 'node:test'; test('fake', () => {});" } }]
        }))
        .unwrap(),
    )
    .unwrap();
    let r1 = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task1.to_str().unwrap(),
            "--repo",
            repo1.to_str().unwrap(),
            "--db",
            tmp.path().join("d1.db").to_str().unwrap(),
            "--provider-script",
            script1.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!r1.status.success());
    let j1: serde_json::Value = serde_json::from_slice(&r1.stdout).unwrap();
    assert_ne!(j1["deliveryStatus"], "delivered");
    assert_eq!(head_commit(&repo1).unwrap(), base1);

    // 2. Path traversal escape
    let script2 = tmp.path().join("s2.json");
    fs::write(
        &script2,
        serde_json::to_string(&json!({
            "attempts": [{ "edits": { "../escape.mjs": "export default 1;" } }]
        }))
        .unwrap(),
    )
    .unwrap();
    let r2 = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task1.to_str().unwrap(),
            "--repo",
            repo1.to_str().unwrap(),
            "--db",
            tmp.path().join("d2.db").to_str().unwrap(),
            "--provider-script",
            script2.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!r2.status.success());
    assert!(!tmp.path().join("escape.mjs").exists());

    // 3. Exhausted retries (all failing)
    let script3 = tmp.path().join("s3.json");
    fs::write(
        &script3,
        serde_json::to_string(&json!({
            "attempts": [
                { "edits": { "src/math.mjs": "export function mul(a, b) { return 0; }\n" }, "actualCost": 5 },
                { "edits": { "src/math.mjs": "export function mul(a, b) { return 1; }\n" }, "actualCost": 5 }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let task3 = tmp.path().join("t3.json");
    fs::write(
        &task3,
        serde_json::to_string(&json!({
            "taskId": "all-fail", "title": "t", "prompt": "p", "testFiles": ["test/math.test.mjs"], "maxAttempts": 2
        }))
        .unwrap(),
    )
    .unwrap();
    let r3 = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task3.to_str().unwrap(),
            "--repo",
            repo1.to_str().unwrap(),
            "--db",
            tmp.path().join("d3.db").to_str().unwrap(),
            "--provider-script",
            script3.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!r3.status.success());
    let j3: serde_json::Value = serde_json::from_slice(&r3.stdout).unwrap();
    assert_eq!(j3["deliveryStatus"], "pending");
    assert_eq!(j3["settlement"]["settled"], 10);
    assert_eq!(head_commit(&repo1).unwrap(), base1);

    // 4. Ambiguous / unknown settlement blocks delivery even after post-merge verify passed
    let repo4 = tmp.path().join("r4");
    init_single_file_repo(&repo4);
    let script4 = tmp.path().join("s4.json");
    fs::write(
        &script4,
        serde_json::to_string(&json!({
            "attempts": [{
                "edits": { "src/math.mjs": "export function mul(a, b) { return a * b; }\n" },
                "markUnknown": true,
                "unknownReason": "billing timeout"
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    let r4 = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task1.to_str().unwrap(),
            "--repo",
            repo4.to_str().unwrap(),
            "--db",
            tmp.path().join("d4.db").to_str().unwrap(),
            "--provider-script",
            script4.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!r4.status.success());
    let j4: serde_json::Value = serde_json::from_slice(&r4.stdout).unwrap();
    assert_ne!(j4["deliveryStatus"], "delivered");
    assert_eq!(j4["settlement"]["unknownPendingCount"], 1);
    assert_eq!(j4["replay"]["ok"], true);
}

#[test]
fn v014_refuses_delivery_on_baseline_drift_and_post_merge_failure() {
    let tmp = TempDir::new().unwrap();

    // Baseline drift triggered between worktree verify and merge check
    let repo_drift = tmp.path().join("repo-drift");
    let base_drift = init_single_file_repo(&repo_drift);
    let task = tmp.path().join("task.json");
    let script = tmp.path().join("script.json");
    fs::write(
        &task,
        serde_json::to_string(&json!({
            "taskId": "drift-task", "title": "t", "prompt": "p", "testFiles": ["test/math.test.mjs"], "allowFiles": ["src/math.mjs"]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script,
        serde_json::to_string(&json!({
            "attempts": [{ "edits": { "src/math.mjs": "export function mul(a, b) { return a * b; }\n" }, "actualCost": 7 }]
        }))
        .unwrap(),
    )
    .unwrap();

    let report = run_task_pipeline_with_hook(
        &PipelineOptions {
            task_path: task,
            repo_dir: repo_drift.clone(),
            db_path: tmp.path().join("drift.db"),
            provider: PipelineProviderSource::ScriptPath(script),
            idempotency_prefix: None,
            timeout_ms: 15_000,
        },
        Some(&|repo| {
            fs::write(repo.join("USER_COMMIT.txt"), "user work\n").unwrap();
            let _ = git(repo, &["add", "USER_COMMIT.txt"]).unwrap();
            let _ = git(repo, &["commit", "-m", "user advanced head"]).unwrap();
        }),
    )
    .unwrap();

    assert!(!report.ok);
    assert_eq!(report.merge.status, MergeStatus::Drifted);
    assert_ne!(report.delivery_status, DeliveryStatus::Delivered);
    assert_ne!(head_commit(&repo_drift).unwrap(), base_drift);
    assert!(report.artifacts.iter().any(|p| p.ends_with(".patch")));
    assert!(report.replay.as_ref().unwrap().ok);

    // Post-merge failure (untracked/existing extra file in main repo breaks merged code)
    let repo_pm = tmp.path().join("repo-pm");
    let _ = init_multi_file_repo(&repo_pm);
    // Add an untracked check module only present in main repo? Better: test checks an untracked config file!
    fs::write(
        repo_pm.join("test/multi.test.mjs"),
        "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport fs from 'node:fs';\nimport { incTwice } from '../src/b.mjs';\ntest('incTwice', () => { assert.equal(incTwice(5), 7); assert.equal(fs.existsSync('UNTRACKED_GATE.flag'), false); });\n",
    )
    .unwrap();
    let base_pm = commit_all(&repo_pm, "update test with main-repo gate").unwrap();
    assert_ne!(base_pm, "");
    // Write UNTRACKED_GATE.flag AFTER initial baseline commit (so worktree doesn't see it, main repo does!)
    fs::write(repo_pm.join("UNTRACKED_GATE.flag"), "fail post-merge\n").unwrap();

    let task_pm = tmp.path().join("task-pm.json");
    let script_pm = tmp.path().join("script-pm.json");
    fs::write(
        &task_pm,
        serde_json::to_string(&json!({
            "taskId": "pm-fail", "title": "t", "prompt": "p", "testFiles": ["test/multi.test.mjs"], "allowFiles": ["src/a.mjs", "src/b.mjs"]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &script_pm,
        serde_json::to_string(&json!({
            "attempts": [{
                "edits": {
                    "src/a.mjs": "export function inc(x) { return x + 1; }\n",
                    "src/b.mjs": "import { inc } from './a.mjs';\nexport function incTwice(x) { return inc(inc(x)); }\n"
                },
                "actualCost": 9
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    let rep_pm = run_task_pipeline_with_hook(
        &PipelineOptions {
            task_path: task_pm,
            repo_dir: repo_pm.clone(),
            db_path: tmp.path().join("pm.db"),
            provider: PipelineProviderSource::ScriptPath(script_pm),
            idempotency_prefix: None,
            timeout_ms: 15_000,
        },
        None,
    )
    .unwrap();

    assert!(!rep_pm.ok);
    assert_eq!(rep_pm.merge.status, MergeStatus::RolledBack);
    assert!(rep_pm.merge.rolled_back);
    assert_ne!(rep_pm.delivery_status, DeliveryStatus::Delivered);
    assert_eq!(head_commit(&repo_pm).unwrap(), base_pm);
    assert!(repo_pm.join("UNTRACKED_GATE.flag").exists());
    assert!(rep_pm.replay.as_ref().unwrap().ok);
}
