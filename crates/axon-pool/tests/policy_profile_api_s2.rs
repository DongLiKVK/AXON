//! Dynamic-port E2E tests for `/api/policy-profile` and `/api/policy-profile/rollback`.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use axon_pool::daemon::DEFAULT_INLINE_UTF16_LIMIT;
use axon_pool::policy_profile::{MAX_POLICY_HISTORY, PolicyProfile};
use axon_pool::{DaemonHandle, DaemonOptions, PoolConfig, PoolLedger, PoolScheduler, spawn_daemon};
use serde_json::{Value, json};
use tempfile::TempDir;

const DEFAULT_POLICY_SHA256: &str =
    "35f8ffbcaa48426cc92d5b251111dbf241b1e9e10b45ea782601835729009a3e";

fn spawn_isolated_daemon(tmp: &TempDir) -> DaemonHandle {
    let db = tmp.path().join("ledger.sqlite");
    let cfg_path = tmp.path().join("pool.toml");
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    let ledger = PoolLedger::open(&db).expect("open ledger");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("create scheduler"));
    spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: cfg_path,
            db_path: db,
            allow_writer: false,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        scheduler,
    )
    .expect("spawn isolated daemon")
}

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, String, Value) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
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
    let (head, raw_body) = resp.split_once("\r\n\r\n").expect("split http response");
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .expect("http status");
    let json_val = serde_json::from_str(raw_body).expect("json body");
    (status, head.to_ascii_lowercase(), json_val)
}

fn default_profile_json() -> Value {
    serde_json::to_value(PolicyProfile::default()).expect("serialize default profile")
}

#[test]
fn policy_profile_get_initial_defaults_and_empty_rollback_409() {
    let tmp = TempDir::new().expect("tempdir");
    let daemon = spawn_isolated_daemon(&tmp);

    let (status, head, body) = http_req(daemon.port(), "GET", "/api/policy-profile", None, None);
    assert_eq!(status, 200);
    assert!(head.contains("cache-control: no-store"));
    assert_eq!(body["ok"], true);
    assert_eq!(body["profile"], default_profile_json());
    assert_eq!(body["policySha256"], DEFAULT_POLICY_SHA256);
    assert_eq!(body["version"], 1);
    assert_eq!(body["canRollback"], false);
    assert!(body["previousPolicySha256"].is_null());
    assert!(body["lastSourceCycleId"].is_null());
    assert!(body["lastReason"].is_null());
    assert_eq!(body["historyDepth"], 0);
    assert_eq!(body["maxHistory"], MAX_POLICY_HISTORY);

    let (rb_status, _, rb_body) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        Some(daemon.control_token()),
        None,
    );
    assert_eq!(rb_status, 409);
    assert_eq!(rb_body["ok"], false);
    assert_eq!(rb_body["code"], "no_previous_policy");

    daemon.stop();
}

#[test]
fn policy_profile_put_rejects_invalid_and_keeps_active_state_clean() {
    let tmp = TempDir::new().expect("tempdir");
    let daemon = spawn_isolated_daemon(&tmp);
    let tok = daemon.control_token();

    let (_, _, initial) = http_req(daemon.port(), "GET", "/api/policy-profile", None, None);

    let mut bad_int_min = default_profile_json();
    bad_int_min["tailP95WindowMinSamples"] = json!(4);

    let mut bad_int_max = default_profile_json();
    bad_int_max["hedgeDelayMs"] = json!(25_000);

    let mut bad_float_low = default_profile_json();
    bad_float_low["tailP95DegradeRatio"] = json!(1.04);

    let mut bad_float_high = default_profile_json();
    bad_float_high["symbolPackBudgetRatio"] = json!(0.95);

    let mut bad_cross = default_profile_json();
    bad_cross["cooldownBaseMs"] = json!(20_000);
    bad_cross["cooldownMaxMs"] = json!(10_000);

    let mut unknown_profile_field = default_profile_json();
    unknown_profile_field["unexpectedParam"] = json!(1);

    let mut missing_field = default_profile_json();
    missing_field
        .as_object_mut()
        .expect("object")
        .remove("readDeltaEnabled");

    let cases = vec![
        ("malformed json", "{not-json".to_string()),
        (
            "out of range int min",
            json!({"profile": bad_int_min}).to_string(),
        ),
        (
            "out of range int max",
            json!({"profile": bad_int_max}).to_string(),
        ),
        (
            "out of range float low",
            json!({"profile": bad_float_low}).to_string(),
        ),
        (
            "out of range float high",
            json!({"profile": bad_float_high}).to_string(),
        ),
        (
            "cross field cooldownMaxMs < cooldownBaseMs",
            json!({"profile": bad_cross}).to_string(),
        ),
        (
            "unknown profile field",
            json!({"profile": unknown_profile_field}).to_string(),
        ),
        (
            "unknown top-level field",
            json!({"profile": default_profile_json(), "extraTop": true}).to_string(),
        ),
        (
            "missing required field",
            json!({"profile": missing_field}).to_string(),
        ),
    ];

    for (label, payload) in cases {
        let (status, _, body) = http_req(
            daemon.port(),
            "PUT",
            "/api/policy-profile",
            Some(tok),
            Some(&payload),
        );
        assert_eq!(status, 400, "case `{label}` returned {status}: {body}");
        assert_eq!(body["ok"], false, "case `{label}` body: {body}");
        assert_eq!(
            body["code"], "invalid_policy_profile",
            "case `{label}` body: {body}"
        );
    }

    let (rb_bad_status, _, rb_bad_body) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        Some(tok),
        Some("[]"),
    );
    assert_eq!(rb_bad_status, 400);
    assert_eq!(rb_bad_body["ok"], false);

    // Active state must remain completely untouched after every rejected request.
    let (after_status, _, after) =
        http_req(daemon.port(), "GET", "/api/policy-profile", None, None);
    assert_eq!(after_status, 200);
    assert_eq!(after["profile"], initial["profile"]);
    assert_eq!(after["policySha256"], initial["policySha256"]);
    assert_eq!(after["version"], 1);
    assert_eq!(after["canRollback"], false);

    daemon.stop();
}

#[test]
fn policy_profile_hotload_multistep_rollback_auth_and_methods() {
    let tmp = TempDir::new().expect("tempdir");
    let daemon = spawn_isolated_daemon(&tmp);
    let tok = daemon.control_token();

    // Unauthorized PUT & rollback are rejected with 401.
    let mut p1 = default_profile_json();
    p1["hedgeDelayMs"] = json!(9_000);
    p1["tailP95DegradeRatio"] = json!(2.0);
    let put1_body = json!({
        "profile": p1,
        "sourceCycleId": "cycle-1",
        "reason": "lower hedge delay"
    })
    .to_string();

    let (u1, _, _) = http_req(
        daemon.port(),
        "PUT",
        "/api/policy-profile",
        None,
        Some(&put1_body),
    );
    assert_eq!(u1, 401);
    let (u2, _, _) = http_req(
        daemon.port(),
        "PUT",
        "/api/policy-profile",
        Some("wrong-token"),
        Some(&put1_body),
    );
    assert_eq!(u2, 401);
    let (u3, _, _) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        None,
        None,
    );
    assert_eq!(u3, 401);

    // Unsupported HTTP methods return 405.
    let (m1, _, _) = http_req(
        daemon.port(),
        "DELETE",
        "/api/policy-profile",
        Some(tok),
        None,
    );
    assert_eq!(m1, 405);
    let (m2, _, _) = http_req(
        daemon.port(),
        "GET",
        "/api/policy-profile/rollback",
        Some(tok),
        None,
    );
    assert_eq!(m2, 405);

    // First valid update (v1 -> v2).
    let (s1, _, r1) = http_req(
        daemon.port(),
        "PUT",
        "/api/policy-profile",
        Some(tok),
        Some(&put1_body),
    );
    assert_eq!(s1, 200, "put1 response: {r1}");
    assert_eq!(r1["ok"], true);
    assert_eq!(r1["previousPolicySha256"], DEFAULT_POLICY_SHA256);
    assert_eq!(r1["active"]["version"], 2);
    assert_eq!(r1["active"]["canRollback"], true);
    assert_eq!(r1["active"]["lastSourceCycleId"], "cycle-1");
    assert_eq!(r1["active"]["lastReason"], "lower hedge delay");
    let sha1 = r1["active"]["policySha256"]
        .as_str()
        .expect("sha1")
        .to_string();
    assert_ne!(sha1, DEFAULT_POLICY_SHA256);

    // GET reflects active v2.
    let (gs, _, g2) = http_req(daemon.port(), "GET", "/api/policy-profile", None, None);
    assert_eq!(gs, 200);
    assert_eq!(g2["version"], 2);
    assert_eq!(g2["policySha256"], sha1);
    assert_eq!(g2["previousPolicySha256"], DEFAULT_POLICY_SHA256);
    assert_eq!(g2["historyDepth"], 1);

    // Second valid update (v2 -> v3).
    let mut p2 = p1.clone();
    p2["outputFoldMinLines"] = json!(120);
    p2["readDeltaEnabled"] = json!(false);
    let put2_body = json!({
        "profile": p2,
        "sourceCycleId": "cycle-2",
        "reason": "adjust context fold"
    })
    .to_string();
    let (s2, _, r2) = http_req(
        daemon.port(),
        "PUT",
        "/api/policy-profile",
        Some(tok),
        Some(&put2_body),
    );
    assert_eq!(s2, 200, "put2 response: {r2}");
    assert_eq!(r2["previousPolicySha256"], sha1);
    assert_eq!(r2["active"]["version"], 3);
    let sha2 = r2["active"]["policySha256"]
        .as_str()
        .expect("sha2")
        .to_string();
    assert_ne!(sha2, sha1);

    // First rollback: v3 -> v2.
    let (rb1_s, _, rb1) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        Some(tok),
        Some("{}"),
    );
    assert_eq!(rb1_s, 200, "rb1 response: {rb1}");
    assert_eq!(rb1["ok"], true);
    assert_eq!(rb1["rolledBackFromSha256"], sha2);
    assert_eq!(rb1["active"]["version"], 2);
    assert_eq!(rb1["active"]["policySha256"], sha1);
    assert_eq!(rb1["active"]["canRollback"], true);

    // Second rollback: v2 -> v1 (initial default).
    let (rb2_s, _, rb2) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        Some(tok),
        None,
    );
    assert_eq!(rb2_s, 200, "rb2 response: {rb2}");
    assert_eq!(rb2["rolledBackFromSha256"], sha1);
    assert_eq!(rb2["active"]["version"], 1);
    assert_eq!(rb2["active"]["policySha256"], DEFAULT_POLICY_SHA256);
    assert_eq!(rb2["active"]["canRollback"], false);

    // Third rollback: empty history -> 409 Conflict.
    let (rb3_s, _, rb3) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        Some(tok),
        None,
    );
    assert_eq!(rb3_s, 409);
    assert_eq!(rb3["code"], "no_previous_policy");

    daemon.stop();
}

#[test]
fn policy_profile_rejects_oversized_payload_with_413() {
    let tmp = TempDir::new().expect("tempdir");
    let daemon = spawn_isolated_daemon(&tmp);
    let tok = daemon.control_token();

    let pad = "a".repeat(65 * 1024);
    let big_put = json!({
        "profile": default_profile_json(),
        "reason": pad
    })
    .to_string();
    let (s_put, _, b_put) = http_req(
        daemon.port(),
        "PUT",
        "/api/policy-profile",
        Some(tok),
        Some(&big_put),
    );
    assert_eq!(s_put, 413);
    assert_eq!(b_put["code"], "payload_too_large");

    let big_rb = format!("{{\"note\":\"{}\"}}", "x".repeat(65 * 1024));
    let (s_rb, _, b_rb) = http_req(
        daemon.port(),
        "POST",
        "/api/policy-profile/rollback",
        Some(tok),
        Some(&big_rb),
    );
    assert_eq!(s_rb, 413);
    assert_eq!(b_rb["code"], "payload_too_large");

    daemon.stop();
}

#[test]
fn policy_profile_hotpath_mappings_and_rollback_affect_scheduler_and_cooldown() {
    use axon_pool::policy_profile::{PolicyProfile, PolicyProfileStore};
    use axon_pool::scheduler_writer_policy::{
        compute_error_cooldown_ms_with_bounds, compute_fast_timeout_cooldown_ms_with_bounds,
        compute_slot_cooldown_ms_with_bounds,
    };
    use axon_pool::{PoolConfig, PoolError, PoolLedger, PoolScheduler};
    use axon_router::OnlineRoutingPolicy;

    // 1. Default profile maps identically to base OnlineRoutingPolicy and budget defaults.
    let store = Arc::new(PolicyProfileStore::new());
    let tmp = TempDir::new().expect("tempdir");
    let ledger = PoolLedger::open(&tmp.path().join("sched.db")).expect("open ledger");
    let sched = PoolScheduler::new(PoolConfig::default(), ledger)
        .expect("scheduler")
        .with_policy_profile(Arc::clone(&store));

    let base_online = OnlineRoutingPolicy::default();
    assert_eq!(sched.effective_online_policy(), base_online);
    assert_eq!(
        sched
            .active_policy_profile()
            .effective_symbol_pack_budget(None),
        axon_pool::context_pack::DEFAULT_CONTEXT_BUDGET_BYTES
    );
    assert_eq!(
        sched.active_policy_profile().reference_file_limits(),
        (8, 65_536)
    );
    assert!(sched.active_policy_profile().read_delta_enabled);

    // 2. Hot-update all 11 parameters and assert live scheduler/cooldown/context helpers reflect them.
    let updated = PolicyProfile {
        tail_p95_window_min_samples: 12,
        tail_p95_degrade_ratio: 2.25,
        hedge_delay_ms: 9_000,
        cooldown_base_ms: 10_000,
        cooldown_max_ms: 25_000,
        recovery_probe_interval: 35,
        symbol_pack_budget_ratio: 0.9,
        reference_files_max_count: 3,
        reference_files_max_bytes: 12_288,
        output_fold_min_lines: 40,
        read_delta_enabled: false,
        ..PolicyProfile::default()
    };
    store
        .apply_update(
            updated.clone(),
            Some("cyc-1".into()),
            Some("hotpath-test".into()),
        )
        .expect("apply update");

    let eff = sched.effective_online_policy();
    assert_eq!(eff.min_samples_for_tail_penalty, 12);
    assert_eq!(eff.tail_recovery_probe_every_n_dispatches, 35);
    assert_eq!(eff.tail_latency_p95_threshold_ms, 45_000);

    let active = sched.active_policy_profile();
    assert_eq!(active.hedge_delay_ms, 9_000);
    assert_eq!(active.effective_symbol_pack_budget(None), 32_768);
    assert_eq!(active.effective_symbol_pack_budget(Some(4_096)), 4_096);
    assert_eq!(active.reference_file_limits(), (3, 12_288));
    assert!(!active.should_fold_output(&"line\n".repeat(39)));
    assert!(active.should_fold_output(&"line\n".repeat(40)));
    assert!(!active.read_delta_enabled);

    assert_eq!(
        compute_slot_cooldown_ms_with_bounds(
            false,
            "http_error",
            0,
            active.cooldown_base_ms,
            active.cooldown_max_ms,
        ),
        10_000
    );
    assert_eq!(
        compute_slot_cooldown_ms_with_bounds(
            false,
            "http_error",
            5,
            active.cooldown_base_ms,
            active.cooldown_max_ms,
        ),
        25_000
    );
    assert_eq!(
        compute_fast_timeout_cooldown_ms_with_bounds(
            false,
            "timeout",
            0,
            false,
            active.cooldown_base_ms,
            active.cooldown_max_ms,
        ),
        10_000
    );
    assert_eq!(
        compute_error_cooldown_ms_with_bounds(
            &PoolError::Timeout,
            false,
            "timeout",
            2,
            false,
            active.cooldown_base_ms,
            active.cooldown_max_ms,
        ),
        25_000
    );

    // 3. Atomic rollback restores defaults live on the scheduler.
    store.rollback().expect("rollback");
    assert_eq!(sched.effective_online_policy(), base_online);
    assert!(sched.active_policy_profile().read_delta_enabled);
    assert_eq!(
        sched.active_policy_profile().reference_file_limits(),
        (8, 65_536)
    );
}
