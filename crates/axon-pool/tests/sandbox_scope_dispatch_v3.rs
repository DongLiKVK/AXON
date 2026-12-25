//! Wave 2.4 integration tests: Pre-isolation OS sandbox probe gate & `restrictedScopes` projection.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axon_pool::{
    DaemonHardeningConfig, DaemonOptions, PoolConfig, PoolLedger, PoolScheduler,
    spawn_daemon_with_hardening,
};
use axon_security::{SandboxCleanupState, SandboxProbeReport};
use serde_json::{Value, json};
use tempfile::TempDir;

fn post_mcp(port: u16, body: &Value) -> Value {
    let payload = serde_json::to_vec(body).unwrap();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(req.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    serde_json::from_slice(&raw[split + 4..]).unwrap()
}

fn spawn_test_daemon(tmp: &TempDir, hardening: DaemonHardeningConfig) -> axon_pool::DaemonHandle {
    let cfg = PoolConfig::default();
    let db = tmp.path().join("ledger.sqlite");
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open(&db).unwrap()).unwrap());
    let opts = DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: tmp.path().join("state"),
        worktree_dir: tmp.path().join("wt"),
        config_path: tmp.path().join("pool.toml"),
        db_path: db,
        allow_writer: true,
        probe_on_start: false,
        inline_utf16_limit: 8000,
        mcp_token: None,
    };
    spawn_daemon_with_hardening(opts, sched, Default::default(), hardening).unwrap()
}

#[test]
fn unknown_sandbox_cleanup_rejects_writer_delegation_without_fallback() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);

    let hardening = DaemonHardeningConfig {
        restricted_scopes: vec![],
        enforce_sandbox_probe: true,
        sandbox_probe_hook: Some(Arc::new(move || {
            calls_cb.fetch_add(1, Ordering::SeqCst);
            SandboxProbeReport {
                ok: false,
                cleanup_state: SandboxCleanupState::Unknown("profile delete unknown".into()),
                probe_duration_ms: 5,
                reason: Some("UNKNOWN cleanup: profile delete unknown".into()),
                cached: true,
            }
        })),
    };
    let daemon = spawn_test_daemon(&tmp, hardening);
    let resp = post_mcp(
        daemon.port(),
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "axon_dispatch",
                "arguments": {
                    "role": "writer",
                    "workspaceKey": repo.to_string_lossy(),
                    "ownedFiles": ["src/lib.rs"],
                    "prompt": "test"
                }
            }
        }),
    );
    assert_eq!(resp["result"]["isError"], true);
    let text = resp["result"]["content"][0]["text"].as_str().unwrap_or("");
    assert!(
        text.contains("UNKNOWN") || text.contains("sandbox probe"),
        "{text}"
    );
    assert!(calls.load(Ordering::SeqCst) >= 1);
    assert!(
        !tmp.path().join("wt").exists()
            || std::fs::read_dir(tmp.path().join("wt")).unwrap().count() == 0
    );
}

#[test]
fn restricted_scopes_project_tools_list_and_block_tools_call() {
    let tmp = TempDir::new().unwrap();
    let hardening = DaemonHardeningConfig {
        restricted_scopes: vec![
            "readonly_only".into(),
            "no_paid_tier".into(),
            "path_deny:secrets".into(),
        ],
        enforce_sandbox_probe: false,
        sandbox_probe_hook: None,
    };
    let daemon = spawn_test_daemon(&tmp, hardening);

    let list = post_mcp(
        daemon.port(),
        &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
    );
    let tools = list["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    assert!(!names.contains(&"axon_apply_worktree"));
    assert!(!names.contains(&"axon_apply_batch"));
    assert!(!names.contains(&"axon_retry"));
    let disp = tools.iter().find(|t| t["name"] == "axon_dispatch").unwrap();
    assert_eq!(
        disp["inputSchema"]["properties"]["role"]["enum"],
        json!(["readonly"])
    );
    assert_eq!(
        disp["inputSchema"]["properties"]["maxCostTier"]["enum"],
        json!(["free_pool"])
    );

    // Calling blocked writer role directly is still rejected at preflight.
    let writer_call = post_mcp(
        daemon.port(),
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "axon_dispatch",
                "arguments": {
                    "role": "writer",
                    "workspaceKey": tmp.path().to_string_lossy(),
                    "ownedFiles": ["secrets/key.txt"],
                    "maxCostTier": "paid_low",
                    "prompt": "bypass"
                }
            }
        }),
    );
    assert_eq!(writer_call["result"]["isError"], true);
}
