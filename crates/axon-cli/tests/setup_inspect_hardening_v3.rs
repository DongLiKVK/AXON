//! Wave 3.7 integration tests: Live `axon inspect --mcp-check` handshake and `axon setup --rollback`.

use std::process::Command;
use std::sync::Arc;

use axon_pool::{
    DaemonHardeningConfig, DaemonOptions, PoolConfig, PoolLedger, PoolScheduler,
    spawn_daemon_with_hardening,
};
use serde_json::Value;
use tempfile::TempDir;

#[test]
fn axon_inspect_mcp_check_passes_live_daemon_handshake() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("ledger.sqlite");
    let sched = Arc::new(
        PoolScheduler::new(PoolConfig::default(), PoolLedger::open(&db).unwrap()).unwrap(),
    );
    let daemon = spawn_daemon_with_hardening(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: tmp.path().join("pool.toml"),
            db_path: db,
            allow_writer: false,
            probe_on_start: false,
            inline_utf16_limit: 8000,
            mcp_token: None,
        },
        sched,
        Default::default(),
        DaemonHardeningConfig {
            restricted_scopes: vec![],
            enforce_sandbox_probe: false,
            sandbox_probe_hook: None,
        },
    )
    .unwrap();
    let mcp_url = format!("http://127.0.0.1:{}/mcp", daemon.port());
    let out = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["inspect", "--mcp-check", "--mcp-url", &mcp_url, "--json"])
        .env("USERPROFILE", tmp.path())
        .env("HOME", tmp.path())
        .env("CODEX_HOME", tmp.path().join(".codex"))
        .env("CLAUDE_CONFIG_DIR", tmp.path().join(".claude"))
        .env("DSH_HOME", tmp.path().join(".dsh"))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["ok"], true);
    assert_eq!(report["mcpHandshake"]["initializeOk"], true);
    assert_eq!(report["mcpHandshake"]["pingOk"], true);
    assert_eq!(report["mcpHandshake"]["toolsListOk"], true);
    assert!(report["mcpHandshake"]["toolCount"].as_u64().unwrap() >= 2);
}

#[test]
fn axon_setup_rollback_restores_pre_write_snapshot() {
    let tmp = TempDir::new().unwrap();
    let snap_dir = tmp.path().join("snaps");
    let snap_id = "snap_1000_claude_deadbeef";
    let snap_path = snap_dir.join(snap_id);
    std::fs::create_dir_all(snap_path.join("files")).unwrap();

    let target = tmp.path().join("settings.json");
    let orig = b"{\n  // keep comment\n  \"theme\": \"dark\"\n}\n";
    std::fs::write(&target, b"{\"mutated\":true}\n").unwrap();
    std::fs::write(snap_path.join("files/0.bak"), orig).unwrap();
    let sha = axon_core::sha256_hex(orig);
    let manifest = serde_json::json!({
        "snapshotId": snap_id,
        "host": "claude",
        "createdAtMs": 1000,
        "entries": [{
            "targetPath": target.to_string_lossy(),
            "existed": true,
            "backupRelPath": "files/0.bak",
            "sha256Before": sha
        }]
    });
    std::fs::write(
        snap_path.join("manifest.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["setup", "--rollback", "--host", "claude", "--json"])
        .env("AXON_SETUP_SNAPSHOT_DIR", &snap_dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let rep: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rep["ok"], true);
    assert_eq!(rep["snapshotId"], snap_id);
    assert_eq!(std::fs::read(&target).unwrap(), orig);
}
