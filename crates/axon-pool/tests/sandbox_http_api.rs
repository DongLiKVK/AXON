//! Integration tests for `axon-pool` loopback `/api/sandbox/*` routes.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use axon_pool::config::PoolConfig;
use axon_pool::daemon::{DaemonOptions, spawn_daemon};
use axon_pool::ledger::PoolLedger;
use axon_pool::scheduler::PoolScheduler;
use serde_json::Value;

fn http_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let payload = body.unwrap_or("");
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n",
        addr.port()
    );
    if let Some(token) = auth {
        req.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if !payload.is_empty() {
        req.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        ));
    }
    req.push_str("\r\n");
    req.push_str(payload);
    stream.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    let status = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_part = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b)
        .unwrap_or("")
        .to_string();
    (status, body_part)
}

#[test]
fn sandbox_http_probe_auth_and_exec() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("pool.db");
    let state_dir = tmp.path().join("state");
    let worktree_dir = tmp.path().join("wt");
    let ws = tmp.path().join("workspace");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&worktree_dir).unwrap();
    std::fs::create_dir_all(&ws).unwrap();

    let store = PoolLedger::open(&db_path).unwrap();
    let cfg = PoolConfig::default();
    let scheduler = Arc::new(PoolScheduler::new(cfg, store).unwrap());
    let opts = DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir,
        worktree_dir,
        config_path: tmp.path().join("pool.toml"),
        db_path,
        allow_writer: false,
        probe_on_start: false,
        inline_utf16_limit: 4096,
        mcp_token: None,
    };
    let handle = spawn_daemon(opts, scheduler).unwrap();
    let addr = handle.addr();
    let token = handle.control_token().to_string();

    // 1. Probe route is reachable on loopback.
    let (code, body) = http_call(addr, "GET", "/api/sandbox/probe", None, None);
    assert_eq!(code, 200, "probe body: {body}");
    let probe: Value = serde_json::from_str(&body).unwrap();
    if cfg!(windows) {
        assert_eq!(probe["ok"], true, "probe: {probe}");
        assert_eq!(probe["kernel_enforced"], true, "probe: {probe}");
        assert_eq!(probe["backend"], "axon_lpac_job");
    } else {
        assert_eq!(probe["kernel_enforced"], false);
    }

    // 2. Unauthenticated exec must be rejected with 401.
    let exec_body = serde_json::json!({
        "workspace_root": ws,
        "command": "echo hi",
        "profile": "strict",
    })
    .to_string();
    let (unauth_code, _) = http_call(addr, "POST", "/api/sandbox/exec", None, Some(&exec_body));
    assert_eq!(unauth_code, 401);

    // 3. Authenticated exec succeeds inside Windows LPAC+Job.
    let (exec_code, exec_resp) = http_call(
        addr,
        "POST",
        "/api/sandbox/exec",
        Some(&token),
        Some(&exec_body),
    );
    if cfg!(windows) {
        assert_eq!(exec_code, 200, "exec resp: {exec_resp}");
        let res: Value = serde_json::from_str(&exec_resp).unwrap();
        assert_eq!(res["ok"], true, "res: {res}");
        assert_eq!(res["backend"], "axon_lpac_job");
        assert_eq!(res["cleanup_state"], "clean");
        assert!(res["stdout"].as_str().unwrap_or("").contains("hi"));
    } else {
        assert_eq!(exec_code, 501);
    }

    handle.stop();
}
