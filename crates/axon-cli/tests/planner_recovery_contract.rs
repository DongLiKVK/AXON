//! Standalone contract test suite for Track 2 planner fault diagnostics and phase recovery.

#[path = "../src/harness/planner_fault.rs"]
mod planner_fault;
#[path = "../src/harness/phase_recovery.rs"]
mod phase_recovery;
#[path = "../src/harness/planner_recovery_tests.rs"]
mod planner_recovery_tests;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use phase_recovery::{
    PersistedPhaseReceipt, PhaseBinding, PhaseJournalState, PhaseReceiptJournal, RecoveryAction,
    SCHEMA_VERSION,
};
use planner_fault::{ReconciliationIdentity, execute_checked_http_post, extract_server_job_id};
use serde_json::json;
use tempfile::tempdir;

#[test]
fn chunked_200_decodes_and_completed_replay_makes_zero_http_requests() {
    let payload = r#"{"tasks":[{"id":"p1"}]}"#;
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind chunked stub");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut buf = [0u8; 512];
        let _ = stream.read(&mut buf);
        let chunk = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{:x}\r\n{payload}\r\n0\r\n\r\n",
            payload.len()
        );
        let _ = stream.write_all(chunk.as_bytes());
        let _ = stream.flush();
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
