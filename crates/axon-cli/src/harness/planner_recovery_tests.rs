//! Unit and loopback-TCP tests for planner fault diagnostics and durable phase recovery.

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::tempdir;

use super::phase_recovery::{
    PersistedPhaseReceipt, PhaseBinding, PhaseJournalState, PhaseReceiptJournal, RecoveryAction,
    RecoveryBlock, SCHEMA_VERSION,
};
use super::planner_fault::{
    AcceptanceState, FailureStage, PlannerFaultCode, PlannerFaultDiagnostic, RecommendedAction,
    ReconciliationIdentity, RetryDecision, RetryPolicy, RetryStopReason, UsageState,
    classify_empty_plan, classify_http_status, classify_invalid_response, classify_transport_io,
    evaluate_retry_decision, execute_checked_http_post, extract_server_job_id,
    parse_http_status_code, parse_retry_after_ms, redact_diagnostic_text,
};

enum StubAction {
    Response { raw: String },
    DropAfterRead,
    SleepThenResponse { sleep: Duration, raw: String },
}

struct StubServer {
    addr: SocketAddr,
    hits: Arc<AtomicUsize>,
    handle: Option<thread::JoinHandle<()>>,
}

impl StubServer {
    fn spawn(actions: Vec<StubAction>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback stub");
        let addr = listener.local_addr().expect("stub local_addr");
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let handle = thread::spawn(move || {
            for action in actions {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                hits_bg.fetch_add(1, Ordering::SeqCst);
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                drain_http_request(&mut stream);
                match action {
                    StubAction::Response { raw } => {
                        let _ = stream.write_all(raw.as_bytes());
                        let _ = stream.flush();
                    }
                    StubAction::DropAfterRead => {
                        drop(stream);
                    }
                    StubAction::SleepThenResponse { sleep, raw } => {
                        thread::sleep(sleep);
                        let _ = stream.write_all(raw.as_bytes());
                        let _ = stream.flush();
                    }
                }
            }
        });
        Self {
            addr,
            hits,
            handle: Some(handle),
        }
    }

    fn hit_count(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn join(mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn drain_http_request(stream: &mut TcpStream) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    let mut header_end = None;
    let mut content_length = 0usize;
    loop {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if header_end.is_none()
                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    header_end = Some(pos + 4);
                    let head = String::from_utf8_lossy(&buf[..pos]);
                    for line in head.lines() {
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            content_length = v.trim().parse::<usize>().unwrap_or(0);
                        }
                    }
                }
                if let Some(end) = header_end
                    && buf.len() >= end + content_length
                {
                    break;
                }
            }
        }
    }
}

fn http_response(status: &str, extra_headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n{body}",
        body.len()
    )
}

fn sample_binding(phase_id: &str) -> PhaseBinding {
    PhaseBinding {
        workspace_root_hash: "ws-hash-aaa".into(),
        goal_hash: "goal-hash-bbb".into(),
        phase_id: phase_id.into(),
        base_head: Some("deadbeef".into()),
        input_digest: "input-digest-ccc".into(),
    }
}

fn sample_recon(phase_id: &str, attempt: &str) -> ReconciliationIdentity {
    ReconciliationIdentity {
        phase_id: phase_id.into(),
        attempt_id: attempt.into(),
        idempotency_key: format!("idem-{phase_id}-{attempt}"),
        request_sha256: "req-sha256-000".into(),
        job_id: None,
    }
}

fn run_planner_with_retry(
    addr: SocketAddr,
    policy: &RetryPolicy,
    budget_checks: &[Result<(), &str>],
) -> (Result<Value, PlannerFaultDiagnostic>, usize) {
    let mut attempts = 0usize;
    let mut elapsed_ms = 0u64;
    loop {
        attempts += 1;
        let result = execute_checked_http_post(
            addr,
            "/v1/plan",
            Some("Bearer unit-test-token"),
            Some("idem-retry-1"),
            br#"{"goal":"test"}"#,
            Duration::from_secs(2),
            policy.max_backoff_ms,
            || {},
        );
        match result {
            Ok(val) => return (Ok(val), attempts),
            Err(mut diag) => {
                if policy.verified_server_idempotent
                    && let Some(status) = diag.http_status
                {
                    diag = classify_http_status(status, diag.retry_after_ms, true)
                        .with_reconciliation(diag.reconciliation);
                }
                let budget = budget_checks
                    .get(attempts.saturating_sub(1))
                    .copied()
                    .unwrap_or(Ok(()));
                let decision = evaluate_retry_decision(
                    &diag,
                    policy,
                    u8::try_from(attempts).unwrap_or(u8::MAX),
                    elapsed_ms,
                    budget,
                );
                match decision {
                    RetryDecision::RetryAfter { delay_ms } => {
                        elapsed_ms = elapsed_ms.saturating_add(delay_ms);
                    }
                    RetryDecision::Stop { .. } => {
                        return (Err(diag.apply_retry_stop(&decision)), attempts);
                    }
                }
            }
        }
    }
}

#[test]
fn parses_http_status_and_retry_after_strictly() {
    assert_eq!(parse_http_status_code("HTTP/1.1 200 OK\r\n"), Some(200));
    assert_eq!(
        parse_http_status_code("HTTP/1.0 429 Too Many\r\n"),
        Some(429)
    );
    assert_eq!(parse_http_status_code("HTTP/1.1 503\r\n"), Some(503));
    for malformed in [
        "",
        "GARBAGE",
        "HTTP/2 200 OK",
        "HTTP/1.1 20 OK",
        "HTTP/1.1 99 Low",
        "HTTP/1.1 600 High",
        "HTTP/1.1 ABC OK",
        "HTTP/1.1 2000 OK",
        " HTTP/1.1 200 OK",
    ] {
        assert_eq!(
            parse_http_status_code(malformed),
            None,
            "input={malformed:?}"
        );
    }

    assert_eq!(parse_retry_after_ms("3", 5_000), Some(3_000));
    assert_eq!(parse_retry_after_ms(" 60 ", 5_000), Some(5_000));
    assert_eq!(parse_retry_after_ms("0", 5_000), Some(0));
    assert_eq!(
        parse_retry_after_ms("99999999999999999999999999", 5_000),
        Some(5_000)
    );
    for invalid in [
        "",
        "-1",
        "+2",
        "2.5",
        "soon",
        "Wed, 21 Oct 2015 07:28:00 GMT",
    ] {
        assert_eq!(
            parse_retry_after_ms(invalid, 5_000),
            None,
            "input={invalid:?}"
        );
    }
}

#[test]
fn classifies_http_fault_statuses_and_usage_states() {
    let cases = [
        (
            "400 Bad Request",
            "",
            r#"{"error":"bad"}"#,
            PlannerFaultCode::InvalidRequest,
            Some(400),
            AcceptanceState::ConfirmedNotAccepted,
            UsageState::ZeroConfirmed,
            RecommendedAction::FixInput,
            false,
        ),
        (
            "401 Unauthorized",
            "",
            r#"{"error":"no auth"}"#,
            PlannerFaultCode::AuthDenied,
            Some(401),
            AcceptanceState::ConfirmedNotAccepted,
            UsageState::ZeroConfirmed,
            RecommendedAction::CheckAuth,
            false,
        ),
        (
            "403 Forbidden",
            "",
            r#"{"error":"forbidden"}"#,
            PlannerFaultCode::AuthDenied,
            Some(403),
            AcceptanceState::ConfirmedNotAccepted,
            UsageState::ZeroConfirmed,
            RecommendedAction::CheckAuth,
            false,
        ),
        (
            "429 Too Many Requests",
            "Retry-After: 4\r\n",
            r#"{"error":"slow down"}"#,
            PlannerFaultCode::RateLimited,
            Some(429),
            AcceptanceState::ConfirmedNotAccepted,
            UsageState::ZeroConfirmed,
            RecommendedAction::WaitAndRetry,
            true,
        ),
        (
            "500 Internal Server Error",
            "",
            r#"{"error":"boom"}"#,
            PlannerFaultCode::ServiceUnavailable,
            Some(500),
            AcceptanceState::Unknown,
            UsageState::Unknown,
            RecommendedAction::Reconcile,
            false,
        ),
        (
            "503 Service Unavailable",
            "Retry-After: 2\r\n",
            r#"{"error":"down"}"#,
            PlannerFaultCode::ServiceUnavailable,
            Some(503),
            AcceptanceState::Unknown,
            UsageState::Unknown,
            RecommendedAction::Reconcile,
            false,
        ),
    ];

    for (status_line, extra, body, code, http, accept, usage, action, retryable) in cases {
        let server = StubServer::spawn(vec![StubAction::Response {
            raw: http_response(status_line, extra, body),
        }]);
        let sent = Arc::new(AtomicBool::new(false));
        let sent_flag = Arc::clone(&sent);
        let err = execute_checked_http_post(
            server.addr,
            "/v1/plan",
            None,
            Some("k1"),
            b"{}",
            Duration::from_secs(2),
            10_000,
            || sent_flag.store(true, Ordering::SeqCst),
        )
        .expect_err("expected fault diagnostic");
        assert!(sent.load(Ordering::SeqCst));
        assert_eq!(err.reason_code, code);
        assert_eq!(err.http_status, http);
        assert_eq!(err.acceptance_state, accept);
        assert_eq!(err.usage_state, usage);
        assert_eq!(err.recommended_action, action);
        assert_eq!(err.retryable, retryable);
        assert_eq!(err.reconciliation.job_id, None);
        if code == PlannerFaultCode::RateLimited {
            assert_eq!(err.retry_after_ms, Some(4_000));
        }
        server.join();
    }
}

#[test]
fn classifies_transport_decode_and_empty_plan_faults() {
    // Connection refused -> ConnectFailed, ZeroConfirmed, request_sent = false.
    let closed_listener = TcpListener::bind("127.0.0.1:0").expect("bind temp");
    let refused_addr = closed_listener.local_addr().expect("addr");
    drop(closed_listener);
    let sent = Arc::new(AtomicBool::new(false));
    let sent_flag = Arc::clone(&sent);
    let err = execute_checked_http_post(
        refused_addr,
        "/v1/plan",
        None,
        None,
        b"{}",
        Duration::from_secs(5),
        5_000,
        || sent_flag.store(true, Ordering::SeqCst),
    )
    .expect_err("expected connection refused");
    assert!(!sent.load(Ordering::SeqCst));
    assert_eq!(err.reason_code, PlannerFaultCode::ConnectFailed);
    assert_eq!(err.http_status, None);
    assert!(!err.request_sent);
    assert_eq!(err.acceptance_state, AcceptanceState::ConfirmedNotAccepted);
    assert_eq!(err.usage_state, UsageState::ZeroConfirmed);
    assert!(err.retryable);

    // Post-send TCP drop -> DisconnectedAfterSend, Unknown, retryable = false.
    let drop_srv = StubServer::spawn(vec![StubAction::DropAfterRead]);
    let err = execute_checked_http_post(
        drop_srv.addr,
        "/v1/plan",
        None,
        Some("k-drop"),
        br#"{"goal":"drop"}"#,
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect_err("expected disconnect after send");
    assert_eq!(err.reason_code, PlannerFaultCode::DisconnectedAfterSend);
    assert_eq!(err.stage, FailureStage::AwaitResponse);
    assert_eq!(err.http_status, None);
    assert!(err.request_sent);
    assert_eq!(err.acceptance_state, AcceptanceState::Unknown);
    assert_eq!(err.usage_state, UsageState::Unknown);
    assert!(!err.retryable);
    assert_eq!(err.recommended_action, RecommendedAction::Reconcile);
    drop_srv.join();

    // Post-send timeout -> Timeout, Unknown, retryable = false.
    let slow_srv = StubServer::spawn(vec![StubAction::SleepThenResponse {
        sleep: Duration::from_millis(350),
        raw: http_response("200 OK", "", r#"{"tasks":[]}"#),
    }]);
    let err = execute_checked_http_post(
        slow_srv.addr,
        "/v1/plan",
        None,
        Some("k-slow"),
        br#"{"goal":"slow"}"#,
        Duration::from_millis(120),
        5_000,
        || {},
    )
    .expect_err("expected timeout after send");
    assert_eq!(err.reason_code, PlannerFaultCode::Timeout);
    assert_eq!(err.stage, FailureStage::AwaitResponse);
    assert_eq!(err.http_status, None);
    assert!(err.request_sent);
    assert_eq!(err.acceptance_state, AcceptanceState::Unknown);
    assert_eq!(err.usage_state, UsageState::Unknown);
    assert!(!err.retryable);
    slow_srv.join();

    assert_decode_and_empty_plan_faults();
}

fn assert_decode_and_empty_plan_faults() {
    let bad_json_srv = StubServer::spawn(vec![StubAction::Response {
        raw: http_response("200 OK", "", "{not-json"),
    }]);
    let err = execute_checked_http_post(
        bad_json_srv.addr,
        "/v1/plan",
        None,
        None,
        b"{}",
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect_err("expected invalid json");
    assert_eq!(err.reason_code, PlannerFaultCode::InvalidResponse);
    assert_eq!(err.stage, FailureStage::DecodeResponse);
    assert_eq!(err.http_status, None);
    assert_eq!(err.acceptance_state, AcceptanceState::AcceptedFailed);
    assert!(!err.retryable);
    bad_json_srv.join();

    let ok_empty_srv = StubServer::spawn(vec![StubAction::Response {
        raw: http_response("200 OK", "", r#"{"tasks":[]}"#),
    }]);
    let payload = execute_checked_http_post(
        ok_empty_srv.addr,
        "/v1/plan",
        None,
        None,
        b"{}",
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect("valid json payload");
    assert_eq!(payload["tasks"], json!([]));
    assert_eq!(extract_server_job_id(&payload), None);
    let empty_diag = classify_empty_plan(UsageState::Known);
    assert_eq!(empty_diag.reason_code, PlannerFaultCode::EmptyPlan);
    assert_eq!(empty_diag.http_status, None);
    assert_eq!(empty_diag.acceptance_state, AcceptanceState::AcceptedFailed);
    assert_eq!(empty_diag.usage_state, UsageState::Known);
    assert!(!empty_diag.retryable);
    ok_empty_srv.join();

    let pre_timeout = classify_transport_io(FailureStage::Connect, false, true);
    assert_eq!(pre_timeout.reason_code, PlannerFaultCode::Timeout);
    assert_eq!(pre_timeout.stage, FailureStage::Connect);
    assert_eq!(pre_timeout.usage_state, UsageState::ZeroConfirmed);
    assert!(pre_timeout.retryable);
}

#[test]
fn malformed_status_line_never_guesses_http_status() {
    for raw in [
        "HTTP/1.1 ABC Broken\r\n\r\n",
        "HTTP/2 503 Unavailable\r\n\r\n",
        "NOT-HTTP 429\r\n\r\n",
    ] {
        let srv = StubServer::spawn(vec![StubAction::Response {
            raw: raw.to_string(),
        }]);
        let err = execute_checked_http_post(
            srv.addr,
            "/v1/plan",
            None,
            None,
            b"{}",
            Duration::from_secs(2),
            5_000,
            || {},
        )
        .expect_err("malformed status should fail");
        assert_eq!(err.reason_code, PlannerFaultCode::InvalidResponse);
        assert_eq!(err.http_status, None);
        assert_eq!(err.usage_state, UsageState::Unknown);
        srv.join();
    }
}

#[test]
fn redacts_secrets_headers_bodies_and_loopback_addresses() {
    let fake_sk = ["sk", "-", "1234567890abcdef1234567890"].concat();
    let secrets = [
        "AXON_TEST_SECRET_999",
        fake_sk.as_str(),
        "Bearer secret_tok_abc",
        "X-Api-Key: hidden",
    ];
    let body = format!(
        r#"{{"err":"AXON_TEST_SECRET_999 {fake_sk} Bearer secret_tok_abc X-Api-Key: hidden"}}"#
    );
    for status in [
        "400 Bad Request",
        "401 Unauthorized",
        "429 Too Many Requests",
        "500 Internal Server Error",
    ] {
        let srv = StubServer::spawn(vec![StubAction::Response {
            raw: http_response(status, "X-Api-Key: hidden\r\n", &body),
        }]);
        let addr_str = srv.addr.to_string();
        let err = execute_checked_http_post(
            srv.addr,
            "/v1/plan",
            Some("Bearer secret_tok_abc"),
            Some("k-sec"),
            b"{}",
            Duration::from_secs(2),
            5_000,
            || {},
        )
        .expect_err("expected error");
        let serialized = serde_json::to_string(&err).expect("serialize diag");
        for leak in secrets {
            assert!(!serialized.contains(leak), "leaked {leak} in {serialized}");
        }
        assert!(
            !serialized.contains(&addr_str),
            "leaked addr in {serialized}"
        );
        assert!(!serialized.contains("127.0.0.1"), "leaked loopback IP");
        srv.join();
    }

    for unsafe_text in [
        "failed at http://127.0.0.1:8080/v1/plan",
        "Authorization: Bearer abc",
        "X-Api-Key: hidden",
        "ipv6 [::1]:9000 down",
        "AXON_TEST_SECRET_999",
        "line1\nline2",
        r#"{"raw":"body"}"#,
    ] {
        let clean = redact_diagnostic_text(unsafe_text);
        assert_eq!(
            clean, "upstream diagnostic details redacted",
            "raw={unsafe_text}"
        );
    }
    assert_eq!(redact_diagnostic_text("malformed_json"), "malformed_json");
    let invalid_diag = classify_invalid_response(
        "Bearer secret_tok_abc http://127.0.0.1:99",
        UsageState::Unknown,
    );
    assert!(!invalid_diag.summary.contains("secret_tok_abc"));
    assert!(!invalid_diag.summary.contains("127.0.0.1"));
}

fn default_retry_policy() -> RetryPolicy {
    RetryPolicy {
        max_retries: 2,
        base_backoff_ms: 10,
        max_backoff_ms: 100,
        deadline_ms: 1_000,
        verified_server_idempotent: false,
    }
}

#[test]
fn retry_loop_enforces_bounds_and_idempotency() {
    let policy = default_retry_policy();
    // 429 -> 200 succeeds with exactly 2 requests and extracts real jobId only when present.
    let srv_429_ok = StubServer::spawn(vec![
        StubAction::Response {
            raw: http_response("429 Too Many Requests", "Retry-After: 0\r\n", "{}"),
        },
        StubAction::Response {
            raw: http_response(
                "200 OK",
                "",
                r#"{"tasks":[{"id":"t1"}],"jobId":"job-real-42"}"#,
            ),
        },
    ]);
    let (res, hits) = run_planner_with_retry(srv_429_ok.addr, &policy, &[]);
    let val = res.expect("429 -> 200 should succeed");
    assert_eq!(hits, 2);
    assert_eq!(srv_429_ok.hit_count(), 2);
    assert_eq!(extract_server_job_id(&val), Some("job-real-42".into()));
    srv_429_ok.join();

    // max_retries = 0 stops at 1 on 429 and preserves both reasons.
    let srv_zero = StubServer::spawn(vec![StubAction::Response {
        raw: http_response("429 Too Many Requests", "Retry-After: 1\r\n", "{}"),
    }]);
    let zero_policy = RetryPolicy {
        max_retries: 0,
        ..policy
    };
    let (res, hits) = run_planner_with_retry(srv_zero.addr, &zero_policy, &[]);
    let err = res.expect_err("should stop");
    assert_eq!(hits, 1);
    assert_eq!(err.original_failure_reason.as_deref(), Some("rate_limited"));
    assert_eq!(err.retry_stop_reason.as_deref(), Some("max_retries_zero"));
    srv_zero.join();

    // Post-send TCP drop stops at 1 even with max_retries = 2.
    let srv_drop = StubServer::spawn(vec![StubAction::DropAfterRead]);
    let (res, hits) = run_planner_with_retry(srv_drop.addr, &policy, &[]);
    let err = res.expect_err("post-send drop must not auto-retry");
    assert_eq!(hits, 1);
    assert_eq!(
        err.original_failure_reason.as_deref(),
        Some("disconnected_after_send")
    );
    assert_eq!(
        err.retry_stop_reason.as_deref(),
        Some("acceptance_unknown_no_retry")
    );
    srv_drop.join();
}

#[test]
fn retry_loop_enforces_503_idempotency_budget_and_deadline() {
    let policy = default_retry_policy();
    // 503 without verified idempotency stops at 1.
    let srv_503_no_idem = StubServer::spawn(vec![StubAction::Response {
        raw: http_response("503 Service Unavailable", "", "{}"),
    }]);
    let (res, hits) = run_planner_with_retry(srv_503_no_idem.addr, &policy, &[]);
    let err = res.expect_err("503 without idempotency must stop");
    assert_eq!(hits, 1);
    assert_eq!(
        err.original_failure_reason.as_deref(),
        Some("service_unavailable")
    );
    assert_eq!(
        err.retry_stop_reason.as_deref(),
        Some("acceptance_unknown_no_retry")
    );
    srv_503_no_idem.join();

    // 503 with verified_server_idempotent retries up to max_retries (1 + 2 = 3 hits).
    let srv_503_idem = StubServer::spawn(vec![
        StubAction::Response {
            raw: http_response("503 Service Unavailable", "Retry-After: 0\r\n", "{}"),
        },
        StubAction::Response {
            raw: http_response("503 Service Unavailable", "Retry-After: 0\r\n", "{}"),
        },
        StubAction::Response {
            raw: http_response("503 Service Unavailable", "Retry-After: 0\r\n", "{}"),
        },
    ]);
    let idem_policy = RetryPolicy {
        verified_server_idempotent: true,
        ..policy
    };
    let (res, hits) = run_planner_with_retry(srv_503_idem.addr, &idem_policy, &[]);
    let err = res.expect_err("exhausted retries");
    assert_eq!(hits, 3);
    assert_eq!(srv_503_idem.hit_count(), 3);
    assert_eq!(
        err.original_failure_reason.as_deref(),
        Some("service_unavailable")
    );
    assert_eq!(err.retry_stop_reason.as_deref(), Some("retries_exhausted"));
    srv_503_idem.join();

    // Budget-blocked retry preserves both reasons.
    let srv_budget = StubServer::spawn(vec![StubAction::Response {
        raw: http_response("429 Too Many Requests", "Retry-After: 0\r\n", "{}"),
    }]);
    let (res, hits) =
        run_planner_with_retry(srv_budget.addr, &policy, &[Err("budget_usage_unknown")]);
    let err = res.expect_err("budget block must stop retry");
    assert_eq!(hits, 1);
    assert_eq!(err.original_failure_reason.as_deref(), Some("rate_limited"));
    assert_eq!(
        err.retry_stop_reason.as_deref(),
        Some("budget_usage_unknown")
    );
    srv_budget.join();

    let rate_diag = classify_http_status(429, Some(500), false);
    assert!(matches!(
        evaluate_retry_decision(&rate_diag, &policy, 1, 0, Err("cap")),
        RetryDecision::Stop {
            reason: RetryStopReason::BudgetExceeded,
            ..
        }
    ));
    assert!(matches!(
        evaluate_retry_decision(&rate_diag, &policy, 1, 950, Ok(())),
        RetryDecision::Stop {
            reason: RetryStopReason::RetryDeadlineExceeded,
            ..
        }
    ));
}

#[test]
fn journal_replays_completed_and_blocks_in_flight() {
    let tmp = tempdir().expect("tempdir");
    let journal = PhaseReceiptJournal::new(tmp.path().join("journal"));
    let binding = sample_binding("phase-01");
    let recon = sample_recon("phase-01", "a1");

    assert_eq!(
        journal
            .begin_attempt(&binding, &recon, false)
            .expect("first begin"),
        RecoveryAction::ProceedFresh
    );

    let fresh_journal = PhaseReceiptJournal::new(tmp.path().join("journal"));
    match fresh_journal.begin_attempt(&binding, &sample_recon("phase-01", "a2"), true) {
        Err(RecoveryBlock::UnknownAcceptanceBlocked { reconciliation, .. }) => {
            assert_eq!(reconciliation.attempt_id, "a1");
            assert_eq!(reconciliation.job_id, None);
        }
        other => panic!("expected UnknownAcceptanceBlocked, got {other:?}"),
    }

    let completed = PersistedPhaseReceipt {
        schema_version: SCHEMA_VERSION,
        binding: binding.clone(),
        state: PhaseJournalState::Completed,
        reconciliation: recon.clone(),
        report: json!({"usageComplete": true, "acceptanceState": "accepted_completed"}),
        receipt_sha256: String::new(),
        completed_writes: vec!["src/a.rs".into()],
    };
    let digest = journal
        .record_terminal(completed)
        .expect("record completed");
    assert_eq!(digest.len(), 64);

    let restarted = PhaseReceiptJournal::new(tmp.path().join("journal"));
    match restarted
        .begin_attempt(&binding, &sample_recon("phase-01", "a3"), true)
        .expect("replay completed")
    {
        RecoveryAction::ReplayCompleted(receipt) => {
            assert_eq!(receipt.completed_writes, vec!["src/a.rs"]);
            assert_eq!(receipt.receipt_sha256, digest);
            assert!(PhaseReceiptJournal::verify_integrity(&receipt));
        }
        other => panic!("expected ReplayCompleted, got {other:?}"),
    }
}

#[test]
fn journal_blocks_binding_mismatch_corruption_and_handles_confirmed_failure() {
    let tmp = tempdir().expect("tempdir");
    let journal = PhaseReceiptJournal::new(tmp.path().join("journal"));
    let binding = sample_binding("phase-01");
    let recon = sample_recon("phase-01", "a1");
    let completed = PersistedPhaseReceipt {
        schema_version: SCHEMA_VERSION,
        binding: binding.clone(),
        state: PhaseJournalState::Completed,
        reconciliation: recon.clone(),
        report: json!({"usageComplete": true, "acceptanceState": "accepted_completed"}),
        receipt_sha256: String::new(),
        completed_writes: vec!["src/a.rs".into()],
    };
    journal
        .record_terminal(completed)
        .expect("record completed");

    for (field, bad_binding) in [
        (
            "workspaceRootHash",
            PhaseBinding {
                workspace_root_hash: "other-ws".into(),
                ..binding.clone()
            },
        ),
        (
            "goalHash",
            PhaseBinding {
                goal_hash: "other-goal".into(),
                ..binding.clone()
            },
        ),
        (
            "baseHead",
            PhaseBinding {
                base_head: Some("cafebabe".into()),
                ..binding.clone()
            },
        ),
        (
            "inputDigest",
            PhaseBinding {
                input_digest: "other-input".into(),
                ..binding.clone()
            },
        ),
    ] {
        match journal.begin_attempt(&bad_binding, &recon, false) {
            Err(RecoveryBlock::BindingMismatch { mismatched_fields }) => {
                assert_eq!(mismatched_fields, vec![field]);
            }
            other => panic!("expected BindingMismatch({field}), got {other:?}"),
        }
    }

    let jdir = tmp.path().join("journal");
    let src_file = jdir.join("phase-01.receipt.json");
    let dst_file = jdir.join("phase-02.receipt.json");
    fs::copy(&src_file, &dst_file).expect("copy receipt");
    let bad_id = journal.begin_attempt(
        &sample_binding("phase-02"),
        &sample_recon("phase-02", "a1"),
        false,
    );
    assert!(
        matches!(bad_id, Err(RecoveryBlock::BindingMismatch { mismatched_fields }) if mismatched_fields == vec!["phaseId"])
    );

    fs::write(
        jdir.join("phase-corrupt.receipt.json"),
        b"{\"schemaVersion\":1,",
    )
    .expect("write truncated");
    let bad_c = journal.begin_attempt(
        &sample_binding("phase-corrupt"),
        &sample_recon("phase-corrupt", "a1"),
        false,
    );
    assert!(matches!(bad_c, Err(RecoveryBlock::CorruptReceipt { .. })));

    let tampered = fs::read_to_string(&src_file)
        .expect("read receipt")
        .replace("src/a.rs", "src/evil.rs");
    fs::write(jdir.join("phase-tampered.receipt.json"), tampered).expect("write tampered");
    assert!(matches!(
        journal.read_receipt("phase-tampered"),
        Err(RecoveryBlock::CorruptReceipt { .. })
    ));

    let failed_binding = sample_binding("phase-failed");
    let failed_rec = PersistedPhaseReceipt {
        schema_version: SCHEMA_VERSION,
        binding: failed_binding.clone(),
        state: PhaseJournalState::Failed,
        reconciliation: sample_recon("phase-failed", "f1"),
        report: json!({"usageComplete": true, "acceptanceState": "confirmed_not_accepted"}),
        receipt_sha256: String::new(),
        completed_writes: Vec::new(),
    };
    journal.record_terminal(failed_rec).expect("record failed");
    let f2 = sample_recon("phase-failed", "f2");
    assert!(matches!(
        journal.begin_attempt(&failed_binding, &f2, false),
        Ok(RecoveryAction::ReplayTerminal(_))
    ));
    assert_eq!(
        journal
            .begin_attempt(&failed_binding, &f2, true)
            .expect("retry confirmed failure"),
        RecoveryAction::ProceedFresh
    );
}

#[test]
fn resolve_journal_dir_never_pollutes_git_status() {
    let tmp = tempdir().expect("tempdir");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).expect("create repo");
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["init", "-q"])
            .status()
            .expect("git init")
            .success()
    );
    let journal_dir = PhaseReceiptJournal::resolve_journal_dir(&repo, None);
    assert!(journal_dir.ends_with(Path::new(".git").join("axon-phase-journals")));

    let journal = PhaseReceiptJournal::new(journal_dir);
    let binding = sample_binding("phase-git");
    assert_eq!(
        journal
            .begin_attempt(&binding, &sample_recon("phase-git", "a1"), false)
            .expect("begin in git common dir"),
        RecoveryAction::ProceedFresh
    );
    let status = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["status", "--short"])
        .output()
        .expect("git status");
    assert!(status.status.success());
    assert!(
        String::from_utf8_lossy(&status.stdout).trim().is_empty(),
        "git status polluted: {}",
        String::from_utf8_lossy(&status.stdout)
    );
}

#[test]
fn non_200_usage_inspection_guards_zero_nonzero_conflicts_and_secrets() {
    let dynamic_key = ["sk", "-", "secret429leaktest1234567890"].concat();
    let bearer_tok = ["Bearer ", "tok_429_hidden_xyz"].concat();

    // 429 with confirmed-zero usage stays ZeroConfirmed and retryable.
    let srv_zero = StubServer::spawn(vec![StubAction::Response {
        raw: http_response(
            "429 Too Many Requests",
            "Retry-After: 1\r\n",
            r#"{"error":"rate limit","usage":{"total_tokens":0,"usageKnown":true}}"#,
        ),
    }]);
    let err = execute_checked_http_post(
        srv_zero.addr,
        "/v1/plan",
        None,
        Some("k-429-zero"),
        b"{}",
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect_err("expected 429");
    srv_zero.join();
    assert_eq!(err.usage_state, UsageState::ZeroConfirmed);
    assert_eq!(err.acceptance_state, AcceptanceState::ConfirmedNotAccepted);
    assert!(err.retryable);
    assert_eq!(
        err.reported_usage
            .as_ref()
            .and_then(|u| u.get("totalTokens")),
        Some(&json!(0))
    );
    assert_eq!(
        err.reported_usage
            .as_ref()
            .and_then(|u| u.get("usageKnown")),
        Some(&json!(true))
    );

    // 429 with non-zero, incomplete, zero-but-incomplete, conflicting, or secret-bearing bodies.
    let cases = [
        (
            r#"{"usage":{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}}"#,
            Some(1000u64),
        ),
        (
            r#"{"usage":{"total_tokens":87,"usageKnown":false,"usageComplete":false}}"#,
            Some(87u64),
        ),
        (
            r#"{"usage":{"total_tokens":0,"usageComplete":false}}"#,
            None,
        ),
        (
            r#"{"usage":{"prompt_tokens":80,"completion_tokens":20,"total_tokens":-5,"cached_tokens":75,"cachedPromptTokens":120}}"#,
            Some(140u64),
        ),
    ];
    for (body, expected_floor) in cases {
        let srv = StubServer::spawn(vec![StubAction::Response {
            raw: http_response("429 Too Many Requests", "Retry-After: 0\r\n", body),
        }]);
        let err = execute_checked_http_post(
            srv.addr,
            "/v1/plan",
            None,
            Some("k-429-case"),
            b"{}",
            Duration::from_secs(2),
            5_000,
            || {},
        )
        .expect_err("expected 429");
        srv.join();
        assert_eq!(
            err.acceptance_state,
            AcceptanceState::Unknown,
            "body={body}"
        );
        assert_eq!(err.usage_state, UsageState::Unknown, "body={body}");
        assert!(!err.retryable, "body={body}");
        let reported = err.reported_usage.expect("reported_usage required");
        assert_eq!(reported["usageKnown"], json!(false));
        assert_eq!(reported["usageComplete"], json!(false));
        assert_eq!(reported["partialKnownFloor"].as_u64(), expected_floor);
    }

    // Secret-bearing 429 body with non-zero usage must not leak into summary, reported_usage, or JSON.
    let secret_body = format!(
        r#"{{"error":"bad {dynamic_key} {bearer_tok}","usage":{{"prompt_tokens":50,"completion_tokens":10,"total_tokens":60}}}}"#
    );
    let srv_sec = StubServer::spawn(vec![StubAction::Response {
        raw: http_response("429 Too Many Requests", "", &secret_body),
    }]);
    let err = execute_checked_http_post(
        srv_sec.addr,
        "/v1/plan",
        None,
        Some("k-429-sec"),
        b"{}",
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect_err("expected 429");
    srv_sec.join();
    let encoded = serde_json::to_string(&err).expect("serialize diag");
    assert!(!err.summary.contains(&dynamic_key));
    assert!(!encoded.contains(&dynamic_key));
    assert!(!encoded.contains("tok_429_hidden_xyz"));
    assert_eq!(err.usage_state, UsageState::Unknown);
    assert!(!err.retryable);
}

fn send_raw_429(raw: String, timeout: Duration) -> PlannerFaultDiagnostic {
    let srv = StubServer::spawn(vec![StubAction::Response { raw }]);
    let err = execute_checked_http_post(
        srv.addr,
        "/v1/plan",
        None,
        Some("k-429-raw"),
        b"{}",
        timeout,
        5_000,
        || {},
    )
    .expect_err("expected 429 fault");
    srv.join();
    err
}

fn assert_unknown_non_retryable_429(diag: &PlannerFaultDiagnostic, secret_marker: Option<&str>) {
    assert_eq!(diag.reason_code, PlannerFaultCode::RateLimited);
    assert_eq!(diag.http_status, Some(429));
    assert_eq!(diag.acceptance_state, AcceptanceState::Unknown);
    assert_eq!(diag.usage_state, UsageState::Unknown);
    assert!(!diag.retryable);
    assert_eq!(diag.recommended_action, RecommendedAction::Reconcile);
    let reported = diag.reported_usage.as_ref().expect("reported_usage");
    assert_eq!(reported["usageKnown"], json!(false));
    assert_eq!(reported["usageComplete"], json!(false));
    if let Some(secret) = secret_marker {
        let encoded = serde_json::to_string(diag).expect("serialize diag");
        assert!(!diag.summary.contains(secret));
        assert!(!encoded.contains(secret));
    }
}

fn chunked_raw(body: &str, include_terminator: bool) -> String {
    let end = if include_terminator { "0\r\n\r\n" } else { "" };
    format!(
        "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n{end}",
        body.len()
    )
}

#[test]
fn non_200_truncated_invalid_oversized_and_unframed_fail_closed() {
    let secret = ["sk", "-", "r4failclosed999988887777"].concat();
    let base_body = format!(r#"{{"error":"{secret}","usage":{{"total_tokens":500}}}}"#);
    let raw_cases = [
        format!(
            "HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{base_body}",
            base_body.len() + 30
        ),
        format!(
            "HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            base_body.len(),
            &base_body[..base_body.len() - 8]
        ),
        chunked_raw(&base_body, false),
        http_response(
            "429 Too Many Requests",
            "Retry-After: 0\r\n",
            &format!(r#"{{"error":"{secret}","usage":{{"total_t"#),
        ),
        "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 4194305\r\nConnection: close\r\n\r\n{}"
            .to_string(),
        format!("HTTP/1.1 429 Too Many Requests\r\nConnection: close\r\n\r\n{base_body}"),
    ];
    for raw in raw_cases {
        let diag = send_raw_429(raw, Duration::from_secs(2));
        assert_unknown_non_retryable_429(&diag, Some(&secret));
    }
}

fn send_stalled_429_body(head: String) -> PlannerFaultDiagnostic {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stall stub");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        drain_http_request(&mut stream);
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.flush();
        thread::sleep(Duration::from_millis(350));
    });
    let diag = execute_checked_http_post(
        addr,
        "/v1/plan",
        None,
        Some("k-429-stall"),
        b"{}",
        Duration::from_millis(150),
        5_000,
        || {},
    )
    .expect_err("stalled 429 body must fail closed");
    handle.join().expect("join stall stub");
    diag
}

#[test]
fn non_200_body_timeouts_and_framed_positive_controls() {
    let nonzero = r#"{"usage":{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}}"#;
    let fixed_nz = send_raw_429(
        http_response("429 Too Many Requests", "Retry-After: 0\r\n", nonzero),
        Duration::from_secs(2),
    );
    let chunk_nz = send_raw_429(chunked_raw(nonzero, true), Duration::from_secs(2));
    for diag in [fixed_nz, chunk_nz] {
        assert_unknown_non_retryable_429(&diag, None);
        assert_eq!(
            diag.reported_usage.unwrap()["partialKnownFloor"],
            json!(1000)
        );
    }

    let stalled_fixed = send_stalled_429_body(
        "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 64\r\nConnection: close\r\n\r\n{\"a\":1"
            .into(),
    );
    let stalled_chunk = send_stalled_429_body(
        "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\n{\"a\""
            .into(),
    );
    assert_unknown_non_retryable_429(&stalled_fixed, None);
    assert_unknown_non_retryable_429(&stalled_chunk, None);

    let zero_body = r#"{"total_tokens":0,"usageKnown":true}"#;
    let zero_wrap = format!(r#"{{"usage":{zero_body}}}"#);
    for raw in [
        http_response("429 Too Many Requests", "Retry-After: 0\r\n", &zero_wrap),
        chunked_raw(&zero_wrap, true),
    ] {
        let diag = send_raw_429(raw, Duration::from_secs(2));
        assert_eq!(diag.reason_code, PlannerFaultCode::RateLimited);
        assert_eq!(diag.usage_state, UsageState::ZeroConfirmed);
        assert_eq!(diag.acceptance_state, AcceptanceState::ConfirmedNotAccepted);
        assert!(diag.retryable);
    }
}
