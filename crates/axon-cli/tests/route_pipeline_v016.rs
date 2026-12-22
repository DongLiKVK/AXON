//! Integration tests for `axon route run` (`v0.1.6`) over loopback HTTP mock servers.

use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::thread;

use axon_cli::git_ops::{commit_all, init_temp_git_repo};
use serde_json::json;
use tempfile::TempDir;

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

fn init_repo(dir: &Path) {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    init_temp_git_repo(dir).unwrap();
    fs::write(dir.join("src/fn.mjs"), "export const dbl = x => x;\n").unwrap();
    fs::write(
        dir.join("test/fn.test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { dbl } from '../src/fn.mjs'; test('dbl', () => assert.equal(dbl(6), 12));\n",
    )
    .unwrap();
    commit_all(dir, "init").unwrap();
}

fn spawn_router_mock_server(
    responses: Vec<(String, Option<u64>)>,
) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        for (content, cost_amount) in responses {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let mut body_json = json!({
                "id": "mock-r",
                "model": "mock",
                "choices": [{ "message": { "role": "assistant", "content": content }, "finish_reason": "stop" }]
            });
            if let Some(c) = cost_amount {
                body_json["usage"] = json!({
                    "prompt_tokens": 10,
                    "completion_tokens": 10,
                    "total_tokens": 20,
                    "cost_unit": "offline_logical_units",
                    "cost_amount": c
                });
            }
            let body = serde_json::to_string(&body_json).unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            s.write_all(resp.as_bytes()).unwrap();
        }
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn v016_low_cost_escalate_falls_back_from_cheap_to_strong_and_delivers() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    let task = tmp.path().join("task.json");
    fs::write(
        &task,
        serde_json::to_string(&json!({
            "taskId": "dbl-fix",
            "title": "Fix dbl",
            "prompt": "Return x * 2",
            "testFiles": ["test/fn.test.mjs"],
            "allowFiles": ["src/fn.mjs"],
            "reservePerAttempt": 30
        }))
        .unwrap(),
    )
    .unwrap();

    let cheap_bad = serde_json::to_string(&json!({
        "edits": { "src/fn.mjs": "export const dbl = x => x + 1;\n" }
    }))
    .unwrap();
    let strong_good = serde_json::to_string(&json!({
        "edits": { "src/fn.mjs": "export const dbl = x => x * 2;\n" }
    }))
    .unwrap();

    let (url, srv) = spawn_router_mock_server(vec![(cheap_bad, Some(5)), (strong_good, Some(15))]);
    let out = Command::new(axon_bin())
        .args([
            "route",
            "run",
            "--strategy",
            "low-cost-escalate",
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            tmp.path().join("esc.db").to_str().unwrap(),
            "--provider-url",
            &url,
            "--budget",
            "60",
            "--json",
        ])
        .output()
        .unwrap();
    srv.join().unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rep: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rep["ok"], true);
    assert_eq!(rep["deliveryStatus"], "delivered");
    assert_eq!(rep["attempts"].as_array().unwrap().len(), 2);
    assert_eq!(rep["attempts"][0]["model"], "cheap");
    assert_eq!(rep["attempts"][1]["model"], "strong");
    assert_eq!(rep["settledBudget"], 20);
    assert_eq!(rep["availableBudget"], 40);
    assert_eq!(rep["replay"]["ok"], true);
}

#[test]
fn v016_budget_cap_and_unknown_cost_hold_stop_conservatively() {
    let tmp = TempDir::new().unwrap();
    let repo1 = tmp.path().join("r1");
    init_repo(&repo1);
    let task = tmp.path().join("task.json");
    fs::write(
        &task,
        serde_json::to_string(&json!({
            "taskId": "dbl-cap",
            "title": "Fix dbl",
            "prompt": "Return x * 2",
            "testFiles": ["test/fn.test.mjs"],
            "allowFiles": ["src/fn.mjs"],
            "reservePerAttempt": 30
        }))
        .unwrap(),
    )
    .unwrap();

    // Budget=20 < reserve=30 -> stops BEFORE calling server.
    let cap_out = Command::new(axon_bin())
        .args([
            "route",
            "run",
            "--strategy",
            "single",
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo1.to_str().unwrap(),
            "--db",
            tmp.path().join("cap.db").to_str().unwrap(),
            "--provider-url",
            "http://127.0.0.1:9",
            "--budget",
            "20",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!cap_out.status.success());
    let cap_j: serde_json::Value = serde_json::from_slice(&cap_out.stdout).unwrap();
    assert_eq!(cap_j["attempts"].as_array().unwrap().len(), 0);
    assert_eq!(cap_j["settledBudget"], 0);

    // Unknown cost (no usage.cost & no actualCost) MUST hold reservation, never coerce to 0.
    let repo2 = tmp.path().join("r2");
    init_repo(&repo2);
    let good = serde_json::to_string(&json!({
        "edits": { "src/fn.mjs": "export const dbl = x => x * 2;\n" }
    }))
    .unwrap();
    let (url, srv) = spawn_router_mock_server(vec![(good, None)]);
    let unk_out = Command::new(axon_bin())
        .args([
            "route",
            "run",
            "--strategy",
            "single",
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo2.to_str().unwrap(),
            "--db",
            tmp.path().join("unk.db").to_str().unwrap(),
            "--provider-url",
            &url,
            "--budget",
            "60",
            "--json",
        ])
        .output()
        .unwrap();
    srv.join().unwrap();
    assert!(!unk_out.status.success());
    let unk_j: serde_json::Value = serde_json::from_slice(&unk_out.stdout).unwrap();
    assert_ne!(unk_j["deliveryStatus"], "delivered");
    assert_eq!(unk_j["unknownPendingCount"], 1);
    assert_eq!(unk_j["unknownHeld"], 30);
    assert_eq!(unk_j["replay"]["ok"], true);
}
