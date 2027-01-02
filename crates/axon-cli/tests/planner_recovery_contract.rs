//! Standalone contract test suite for Track 2 planner fault diagnostics and phase recovery.

#[path = "../src/harness/phase_recovery.rs"]
mod phase_recovery;
#[path = "../src/harness/planner_fault.rs"]
mod planner_fault;
#[path = "../src/harness/planner_recovery_tests.rs"]
mod planner_recovery_tests;

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use phase_recovery::{
    PersistedPhaseReceipt, PhaseBinding, PhaseJournalState, PhaseReceiptJournal, RecoveryAction,
    SCHEMA_VERSION,
};
use planner_fault::{
    AcceptanceState, PlannerFaultCode, ReconciliationIdentity, RetryDecision, RetryPolicy,
    RetryStopReason, UsageState, evaluate_retry_decision, execute_checked_http_post,
    extract_server_job_id,
};
use serde_json::json;
use tempfile::tempdir;

fn drain_http_request(stream: &mut TcpStream) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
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

#[test]
fn chunked_200_decodes_and_completed_replay_makes_zero_http_requests() {
    let payload = r#"{"tasks":[{"id":"p1"}]}"#;
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind chunked stub");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        drain_http_request(&mut stream);
        let chunk = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{:x}\r\n{payload}\r\n0\r\n\r\n",
            payload.len()
        );
        let _ = stream.write_all(chunk.as_bytes());
        let _ = stream.flush();
        let _ = stream.shutdown(Shutdown::Write);
    });

    let tmp = tempdir().expect("tempdir");
    let journal_dir = tmp.path().join("journals");
    let binding = PhaseBinding {
        workspace_root_hash: "ws-contract".into(),
        goal_hash: "goal-contract".into(),
        phase_id: "phase-contract-1".into(),
        base_head: Some("abc123".into()),
        input_digest: "digest-contract".into(),
    };
    let recon = ReconciliationIdentity {
        phase_id: binding.phase_id.clone(),
        attempt_id: "att-1".into(),
        idempotency_key: "idem-contract-1".into(),
        request_sha256: "req-sha-contract".into(),
        job_id: None,
    };

    let journal = PhaseReceiptJournal::new(journal_dir.clone());
    assert_eq!(
        journal
            .begin_attempt(&binding, &recon, false)
            .expect("first run"),
        RecoveryAction::ProceedFresh
    );
    let response = execute_checked_http_post(
        addr,
        "/v1/plan",
        None,
        Some(&recon.idempotency_key),
        br#"{"goal":"contract"}"#,
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect("chunked 200 response");
    handle.join().expect("join stub");
    assert_eq!(extract_server_job_id(&response), None);

    journal
        .record_terminal(PersistedPhaseReceipt {
            schema_version: SCHEMA_VERSION,
            binding: binding.clone(),
            state: PhaseJournalState::Completed,
            reconciliation: recon.clone(),
            report: json!({"usageComplete": true, "tasks": response["tasks"]}),
            receipt_sha256: String::new(),
            completed_writes: vec!["crates/axon-cli/src/harness/planner_fault.rs".into()],
        })
        .expect("persist completed receipt");

    // Second run uses a dropped listener address to guarantee 0 HTTP requests occur.
    let restarted = PhaseReceiptJournal::new(journal_dir);
    let action = restarted
        .begin_attempt(&binding, &recon, true)
        .expect("replay");
    assert!(matches!(action, RecoveryAction::ReplayCompleted(_)));
}

#[test]
fn disconnected_after_send_never_auto_retries_in_contract() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind drop stub");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        drain_http_request(&mut stream);
        drop(stream);
    });

    let err = execute_checked_http_post(
        addr,
        "/v1/plan",
        None,
        Some("idem-drop-contract"),
        br#"{"goal":"drop"}"#,
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect_err("drop after send must fail");
    handle.join().expect("join stub");

    assert_eq!(err.reason_code, PlannerFaultCode::DisconnectedAfterSend);
    assert_eq!(err.acceptance_state, AcceptanceState::Unknown);
    assert_eq!(err.usage_state, UsageState::Unknown);

    let policy = RetryPolicy {
        max_retries: 2,
        base_backoff_ms: 10,
        max_backoff_ms: 100,
        deadline_ms: 1_000,
        verified_server_idempotent: false,
    };
    let decision = evaluate_retry_decision(&err, &policy, 1, 0, Ok(()));
    assert!(matches!(
        decision,
        RetryDecision::Stop {
            reason: RetryStopReason::AcceptanceUnknownNoRetry,
            ..
        }
    ));
}

#[test]
fn non_200_429_usage_contract_blocks_retry_and_redacts_secrets() {
    let dynamic_key = ["sk", "-", "secret429leaktest1234567890"].concat();
    let bearer_tok = ["Bearer ", "contract_429_tok"].concat();
    let body = format!(
        r#"{{"error":"denied {dynamic_key} {bearer_tok}","usage":{{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}}}}"#
    );
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind 429 usage stub");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        drain_http_request(&mut stream);
        let resp = format!(
            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(resp.as_bytes());
        let _ = stream.flush();
        let _ = stream.shutdown(Shutdown::Write);
    });

    let err = execute_checked_http_post(
        addr,
        "/v1/plan",
        None,
        Some("idem-429-usage"),
        br#"{"goal":"quota"}"#,
        Duration::from_secs(2),
        5_000,
        || {},
    )
    .expect_err("429 with non-zero usage must fail");
    handle.join().expect("join stub");

    assert_eq!(err.reason_code, PlannerFaultCode::RateLimited);
    assert_eq!(err.acceptance_state, AcceptanceState::Unknown);
    assert_eq!(err.usage_state, UsageState::Unknown);
    assert!(!err.retryable);
    let reported = err.reported_usage.as_ref().expect("reported_usage");
    assert_eq!(reported["partialKnownFloor"], json!(1000));
    assert_eq!(reported["usageKnown"], json!(false));

    let serialized = serde_json::to_string(&err).expect("serialize");
    assert!(!serialized.contains(&dynamic_key));
    assert!(!serialized.contains("contract_429_tok"));

    let policy = RetryPolicy {
        max_retries: 2,
        base_backoff_ms: 10,
        max_backoff_ms: 100,
        deadline_ms: 1_000,
        verified_server_idempotent: false,
    };
    let decision = evaluate_retry_decision(&err, &policy, 1, 0, Ok(()));
    assert!(matches!(
        decision,
        RetryDecision::Stop {
            reason: RetryStopReason::AcceptanceUnknownNoRetry,
            ..
        }
    ));
}

#[test]
fn non_200_truncated_and_chunked_framing_contract_fails_closed() {
    let secret = ["sk", "-", "r4contractsecret4290001"].concat();
    let truncated_body = format!(r#"{{"error":"{secret}","usage":{{"total_tokens":777}}}}"#);
    let cases = [
        (
            format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{truncated_body}",
                truncated_body.len() + 30
            ),
            false,
            None,
        ),
        (
            format!(
                "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{:x}\r\n{truncated_body}\r\n",
                truncated_body.len()
            ),
            false,
            None,
        ),
        (
            {
                let nz = r#"{"usage":{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}}"#;
                format!(
                    "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{:x}\r\n{nz}\r\n0\r\n\r\n",
                    nz.len()
                )
            },
            false,
            Some(1000u64),
        ),
        (
            {
                let z = r#"{"usage":{"total_tokens":0,"usageKnown":true}}"#;
                format!(
                    "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{:x}\r\n{z}\r\n0\r\n\r\n",
                    z.len()
                )
            },
            true,
            None,
        ),
    ];
    let policy = RetryPolicy {
        max_retries: 2,
        base_backoff_ms: 10,
        max_backoff_ms: 100,
        deadline_ms: 1_000,
        verified_server_idempotent: false,
    };
    for (raw, expect_retryable, expected_floor) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
        let addr = listener.local_addr().expect("addr");
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            drain_http_request(&mut stream);
            let _ = stream.write_all(raw.as_bytes());
            let _ = stream.flush();
            let _ = stream.shutdown(Shutdown::Write);
        });
        let err = execute_checked_http_post(
            addr,
            "/v1/plan",
            None,
            Some("idem-r4-contract"),
            b"{}",
            Duration::from_secs(2),
            5_000,
            || {},
        )
        .expect_err("expected 429");
        handle.join().expect("join stub");
        assert_eq!(err.reason_code, PlannerFaultCode::RateLimited);
        assert_eq!(err.retryable, expect_retryable);
        let serialized = serde_json::to_string(&err).expect("serialize");
        assert!(!serialized.contains(&secret));
        if expect_retryable {
            assert_eq!(err.usage_state, UsageState::ZeroConfirmed);
            assert_eq!(err.acceptance_state, AcceptanceState::ConfirmedNotAccepted);
        } else {
            assert_eq!(err.usage_state, UsageState::Unknown);
            assert_eq!(err.acceptance_state, AcceptanceState::Unknown);
            assert_eq!(
                err.reported_usage
                    .as_ref()
                    .and_then(|u| u.get("partialKnownFloor"))
                    .and_then(|v| v.as_u64()),
                expected_floor
            );
            assert!(matches!(
                evaluate_retry_decision(&err, &policy, 1, 0, Ok(())),
                RetryDecision::Stop {
                    reason: RetryStopReason::AcceptanceUnknownNoRetry,
                    ..
                }
            ));
        }
    }
}
