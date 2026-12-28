//! P0 daemon reliability gates integration tests (S05/S12, network policy wiring,
//! anti-split-brain verification HTTP guard, and empty-receipt rejection).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axon_pool_daemon::{DaemonHandle, DaemonOptions, spawn_daemon};
use axon_pool_scheduler::scheduler::PoolScheduler;
use axon_pool_transport::config::{CostTier, EndpointConfig, PoolConfig};
use axon_pool_transport::http_connect_policy::{ProxyMode, current_connect_policy};
use axon_pool_transport::ledger::{DispatchFinish, DispatchStart, PoolLedger};
use axon_pool_transport::policy_profile::PolicyProfile;
use serde_json::{Value, json};
use tempfile::TempDir;

static POLICY_TEST_LOCK: Mutex<()> = Mutex::new(());

fn spawn_test_daemon(tmp: &TempDir, mut cfg: PoolConfig) -> (DaemonHandle, std::path::PathBuf) {
    let db = tmp.path().join("ledger.sqlite");
    let cfg_path = tmp.path().join("pool.toml");
    cfg.policy.host_guard_enabled = false;
    let ledger = PoolLedger::open(&db).expect("open ledger");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("create scheduler"));
    let handle = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: cfg_path,
            db_path: db.clone(),
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: 16_000,
            mcp_token: None,
        },
        scheduler,
    )
    .expect("spawn daemon");
    (handle, db)
}

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let payload = body.unwrap_or("");
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes()).expect("write request");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read response");
    let (head, raw_body) = resp.split_once("\r\n\r\n").expect("split response");
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .expect("http status");
    let json_val = serde_json::from_str(raw_body).unwrap_or(Value::Null);
    (status, json_val)
}

fn spawn_empty_openai_mock() -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("mock addr").port();
    let handle = thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf);
        let body = json!({
            "id": "chatcmpl-empty",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": { "role": "assistant", "content": "   \n  " },
                "finish_reason": "stop"
            }],
            "usage": { "prompt_tokens": 5, "completion_tokens": 0, "total_tokens": 5 }
        })
        .to_string();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(resp.as_bytes());
    });
    (port, handle)
}

#[test]
fn daemon_startup_applies_network_connect_policy() {
    let _guard = POLICY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().expect("tempdir");
    let mut cfg = PoolConfig::default();
    cfg.policy.connect_prefer_ipv4 = false;
    cfg.policy.connect_timeout_ms = Some(4_321);
    cfg.policy.http_proxy_mode = "direct".to_string();
    cfg.policy.no_proxy = Some("127.0.0.1,internal.local".to_string());

    let (daemon, _) = spawn_test_daemon(&tmp, cfg);
    let active = current_connect_policy();
    assert!(!active.prefer_ipv4);
    assert_eq!(active.connect_timeout_ms, Some(4_321));
    assert_eq!(active.proxy_mode, ProxyMode::Direct);
    assert_eq!(active.no_proxy, "127.0.0.1,internal.local");
    daemon.stop();

    // Restore default policy so other tests in the same process are unaffected.
    axon_pool_transport::set_default_connect_policy(axon_pool_transport::ConnectPolicy::default());
}

#[test]
fn policy_profile_p0_flags_hot_update_and_atomic_rollback() {
    let _guard = POLICY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().expect("tempdir");
    let (daemon, _) = spawn_test_daemon(&tmp, PoolConfig::default());
    let tok = daemon.control_token().to_string();

    let (s0, b0) = http_req(daemon.port(), "GET", "/api/policy-profile", None, None);
    assert_eq!(s0, 200);
    let default_sha = b0["policySha256"]
        .as_str()
        .expect("default sha")
        .to_string();
    assert_eq!(b0["profile"]["hedgeEnabledForCli"], false);
    assert_eq!(b0["profile"]["hedgeAllowHalfOpen"], false);
    assert_eq!(b0["profile"]["strictModelRewrite"], true);
    assert_eq!(b0["profile"]["failureDomainIsolationEnabled"], true);
    assert_eq!(b0["profile"]["retainDirtyTimeoutArtifacts"], true);

    let flipped = PolicyProfile {
        hedge_enabled_for_cli: true,
        hedge_allow_half_open: true,
        strict_model_rewrite: false,
        failure_domain_isolation_enabled: false,
        retain_dirty_timeout_artifacts: false,
        ..PolicyProfile::default()
    };
    let put_body = json!({
        "profile": flipped,
        "sourceCycleId": "cyc-p0",
        "reason": "flip-all-p0-flags",
    })
    .to_string();
    let (s1, b1) = http_req(
        daemon.port(),
        "PUT",
        "/api/policy-profile",
        Some(&tok),
        Some(&put_body),
    );
    assert_eq!(s1, 200, "PUT failed: {b1}");
    let flipped_sha = b1["active"]["policySha256"]
        .as_str()
        .expect("flipped sha")
        .to_string();
    assert_ne!(flipped_sha, default_sha);
    assert_eq!(b1["active"]["profile"]["hedgeEnabledForCli"], true);
    assert_eq!(b1["active"]["profile"]["hedgeAllowHalfOpen"], true);
    assert_eq!(b1["active"]["profile"]["strictModelRewrite"], false);
    assert_eq!(
        b1["active"]["profile"]["failureDomainIsolationEnabled"],
        false
    );
    assert_eq!(
        b1["active"]["profile"]["retainDirtyTimeoutArtifacts"],
        false
    );

    let (s2, b2) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        Some(&tok),
        Some("{}"),
    );
    assert_eq!(s2, 200, "rollback failed: {b2}");
    assert_eq!(b2["rolledBackFromSha256"], flipped_sha);
    assert_eq!(b2["active"]["policySha256"], default_sha);
    assert_eq!(b2["active"]["profile"]["hedgeEnabledForCli"], false);
    assert_eq!(b2["active"]["profile"]["hedgeAllowHalfOpen"], false);
    assert_eq!(b2["active"]["profile"]["strictModelRewrite"], true);
    assert_eq!(
        b2["active"]["profile"]["failureDomainIsolationEnabled"],
        true
    );
    assert_eq!(b2["active"]["profile"]["retainDirtyTimeoutArtifacts"], true);
    daemon.stop();
}

#[test]
fn verify_feedback_rejects_verified_ok_on_non_completed_rows_with_409() {
    let _guard = POLICY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().expect("tempdir");
    let (daemon, db_path) = spawn_test_daemon(&tmp, PoolConfig::default());
    let tok = daemon.control_token().to_string();

    let ledger = PoolLedger::open(&db_path).expect("open ledger");
    for (req_id, status) in [
        ("job_timeout_1", "timeout"),
        ("job_failed_1", "failed"),
        ("job_completed_1", "completed"),
    ] {
        ledger
            .record_start(&DispatchStart {
                request_id: req_id,
                backend_kind: "openai_http",
                slot_id: "slot-a",
                family: "deepseek",
                model: "deepseek-chat",
                cost_tier: CostTier::FreePool.as_str(),
                created_at_ms: 1_000,
                run_id: None,
                logical_task_id: None,
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: Some("writer:other"),
            })
            .expect("record start");
        ledger
            .record_finish(&DispatchFinish {
                request_id: req_id,
                status,
                prompt_tokens: None,
                completion_tokens: None,
                total_tokens: None,
                cached_prompt_tokens: None,
                finish_reason: Some(status),
                cost_known: false,
                cost_unit: None,
                cost_amount: None,
                latency_ms: 100,
                error_code: (status != "completed").then_some(status),
                finished_at_ms: 1_100,
                empty_output: false,
                failure_class: None,
                failure_reason: (status != "completed").then_some(status),
                timings: Default::default(),
                redaction_hits: Some(0),
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
            })
            .expect("record finish");
    }

    for bad_id in ["job_timeout_1", "job_failed_1"] {
        let body = json!({
            "requestId": bad_id,
            "outcome": "verified_ok",
        })
        .to_string();
        let (status, resp) = http_req(
            daemon.port(),
            "POST",
            "/api/verify-feedback",
            Some(&tok),
            Some(&body),
        );
        assert_eq!(
            status, 409,
            "expected 409 for {bad_id}, got {status}: {resp}"
        );
        assert_eq!(resp["code"], "invalid_state_transition");
    }

    let ok_body = json!({
        "requestId": "job_completed_1",
        "outcome": "verified_ok",
    })
    .to_string();
    let (s_ok, b_ok) = http_req(
        daemon.port(),
        "POST",
        "/api/verify-feedback",
        Some(&tok),
        Some(&ok_body),
    );
    assert_eq!(s_ok, 200, "expected 200 for completed row: {b_ok}");
    assert_eq!(b_ok["updated"], true);
    daemon.stop();
}

#[test]
fn mcp_readonly_rejects_empty_receipt_and_never_marks_completed() {
    let _guard = POLICY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (mock_port, mock_handle) = spawn_empty_openai_mock();
    let tmp = TempDir::new().expect("tempdir");
    let cfg = PoolConfig {
        endpoints: vec![EndpointConfig {
            id: "empty-mock".into(),
            family: "openai".into(),
            base_url: format!("http://127.0.0.1:{mock_port}/v1"),
            model: "gpt-test".into(),
            cost_tier: CostTier::FreePool,
            allow_private_network: true,
            ..EndpointConfig::default()
        }],
        ..PoolConfig::default()
    };
    let (daemon, _) = spawn_test_daemon(&tmp, cfg);

    let rpc = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "axon_dispatch",
            "arguments": {
                "role": "readonly",
                "maxCostTier": "free_pool",
                "async": false,
                "prompt": "reply please"
            }
        }
    })
    .to_string();
    let (status, resp) = http_req(daemon.port(), "POST", "/mcp", None, Some(&rpc));
    assert_eq!(status, 200, "mcp response: {resp}");
    let text = resp
        .pointer("/result/content/0/text")
        .and_then(Value::as_str)
        .unwrap_or("{}");
    let payload: Value = serde_json::from_str(text).unwrap_or_else(|_| resp.clone());
    let job_status = payload
        .pointer("/job/status")
        .and_then(Value::as_str)
        .or_else(|| payload.get("status").and_then(Value::as_str));
    assert_ne!(
        job_status,
        Some("completed"),
        "empty receipt must never be marked completed: {resp}"
    );
    let _ = mock_handle.join();
    daemon.stop();
}

#[test]
fn power_status_records_lan_online_count_zero_into_failure_domain() {
    let _guard = POLICY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let online = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let online_srv = Arc::clone(&online);
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind lan gateway mock");
    let gw_port = listener.local_addr().expect("lan addr").port();
    let handle = thread::spawn(move || {
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            let cnt = online_srv.load(std::sync::atomic::Ordering::Acquire);
            let body = json!({
                "ok": true,
                "online_count": cnt,
                "online_nodes": if cnt > 0 { json!({"gpu-a": {"in_flight": 0}}) } else { json!({}) },
                "pools": {
                    "lan-model": { "preferred": ["gpu-a"], "pending_ops": {} }
                },
                "pending_ops": {}
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let tmp = TempDir::new().expect("tempdir");
    let domain_id = "lan-gpu-test-domain";
    let cfg = PoolConfig {
        endpoints: vec![EndpointConfig {
            id: "lan-slot-1".into(),
            family: "qwen".into(),
            base_url: format!("http://127.0.0.1:{gw_port}/v1"),
            model: "lan-model".into(),
            cost_tier: CostTier::FreePool,
            capabilities: vec!["text".into(), "local-gpu".into()],
            allow_private_network: true,
            failure_domain_id: Some(domain_id.into()),
            ..EndpointConfig::default()
        }],
        ..PoolConfig::default()
    };
    let (daemon, _, sched) = spawn_test_daemon_with_scheduler(&tmp, cfg);

    let (st1, _) = http_req(
        daemon.port(),
        "GET",
        "/api/endpoints/power-status?fresh=1",
        None,
        None,
    );
    assert_eq!(st1, 200);
    let now_ms = axon_pool_scheduler::scheduler::wall_now_ms();
    assert_eq!(
        sched
            .failure_domain_tracker()
            .is_domain_unhealthy(domain_id, now_ms),
        Some("failure_domain_open:online_count_zero".to_string())
    );

    online.store(1, std::sync::atomic::Ordering::Release);
    let (st2, _) = http_req(
        daemon.port(),
        "GET",
        "/api/endpoints/power-status?fresh=1",
        None,
        None,
    );
    assert_eq!(st2, 200);
    assert_eq!(
        sched
            .failure_domain_tracker()
            .is_domain_unhealthy(domain_id, axon_pool_scheduler::scheduler::wall_now_ms()),
        None
    );

    let _ = handle.join();
    daemon.stop();
}

fn spawn_test_daemon_with_scheduler(
    tmp: &TempDir,
    mut cfg: PoolConfig,
) -> (DaemonHandle, std::path::PathBuf, Arc<PoolScheduler>) {
    let db = tmp.path().join("ledger.sqlite");
    let cfg_path = tmp.path().join("pool.toml");
    cfg.policy.host_guard_enabled = false;
    let ledger = PoolLedger::open(&db).expect("open ledger");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("create scheduler"));
    let handle = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: cfg_path,
            db_path: db.clone(),
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: 16_000,
            mcp_token: None,
        },
        Arc::clone(&scheduler),
    )
    .expect("spawn daemon");
    (handle, db, scheduler)
}
