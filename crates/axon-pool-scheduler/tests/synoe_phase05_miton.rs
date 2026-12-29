//! Integration tests for Miton 0.5A/0.5B consumption guards and countable loopback
//! HTTP mock endpoints (V1.1.2 §5.3, §6.4–6.7, §9.4–9.5, §19.2–19.6 U01/U02/U05/U07/L05).

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use axon_core::synoe_budget::{
    FreeFaultBudgetLedger, LedgerRequestState, ReconcileOutcome, SpendPermit, SynoeBudgetError,
};
use axon_core::synoe_state::DestinationPolicy;
use axon_pool_scheduler::synoe_admission::{
    EndpointCandidate, MitonDispatchOutcome, MitonDispatchRequest, ModelSelectionPolicy,
    SynoeMitonController, SynoeMitonError,
};
use axon_pool_scheduler::synoe_quota_domain::{
    DomainRejection, EndpointCircuitState, QuotaDomainConfig, QuotaDomainController,
    RequestPriority,
};
use axon_pool_transport::synoe_egress::{
    AccountBillingClass, ControlledEgressGate, ControlledHttpError, EgressEndpointSpec,
    IsolatedCredentialDomain, SynoeEgressError, send_controlled_http_once,
    send_controlled_http_with_zero_byte_reconnect,
};

const DIGEST_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const FAKE_FREE_TOKEN: &str = "fake-free-token-001";
const FAKE_PAID_TOKEN: &str = "fake-paid-trap-999";

#[derive(Clone)]
struct MockReply {
    status: u16,
    reason: &'static str,
    retry_after: Option<String>,
    body: String,
    stream_delay: Option<Duration>,
}

impl MockReply {
    fn ok_usage(total_tokens: u64, receipt_id: &str) -> Self {
        Self {
            status: 200,
            reason: "OK",
            retry_after: None,
            body: format!(
                r#"{{"receipt_id":"{receipt_id}","usage":{{"total_tokens":{total_tokens}}}}}"#
            ),
            stream_delay: None,
        }
    }

    fn status_502() -> Self {
        Self {
            status: 502,
            reason: "Bad Gateway",
            retry_after: None,
            body: r#"{"error":"upstream_bad_gateway"}"#.to_string(),
            stream_delay: None,
        }
    }

    fn status_429(retry_after: Option<&str>) -> Self {
        Self {
            status: 429,
            reason: "Too Many Requests",
            retry_after: retry_after.map(ToString::to_string),
            body: r#"{"error":"rate_limited"}"#.to_string(),
            stream_delay: None,
        }
    }

    fn slow_stream(delay: Duration) -> Self {
        Self {
            status: 200,
            reason: "OK",
            retry_after: None,
            body: r#"{"usage":{"total_tokens":42}}"#.to_string(),
            stream_delay: Some(delay),
        }
    }
}

struct MockEndpoint {
    base_url: String,
    hits: Arc<AtomicUsize>,
    seen_auth: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockEndpoint {
    fn start(responder: impl Fn(usize) -> MockReply + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        listener.set_nonblocking(true).expect("set nonblocking");
        let addr = listener.local_addr().expect("local addr");
        let hits = Arc::new(AtomicUsize::new(0));
        let seen_auth = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));

        let hits_c = Arc::clone(&hits);
        let auth_c = Arc::clone(&seen_auth);
        let stop_c = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_c.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                        let req_text = read_http_request(&mut stream);
                        if req_text.is_empty() {
                            continue;
                        }
                        if let Some(auth) = extract_header(&req_text, "authorization") {
                            auth_c.lock().unwrap().push(auth);
                        }
                        let seq = hits_c.fetch_add(1, Ordering::SeqCst);
                        let reply = responder(seq);
                        write_mock_reply(&mut stream, &reply);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            hits,
            seen_auth,
            stop,
            handle: Some(handle),
        }
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn seen_auth(&self) -> Vec<String> {
        self.seen_auth.lock().unwrap().clone()
    }
}

impl Drop for MockEndpoint {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_request(stream: &mut std::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 2048];
    let mut expected_total: Option<usize> = None;
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if expected_total.is_none()
                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    let head = String::from_utf8_lossy(&buf[..pos]);
                    let cl = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim()
                                .eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    expected_total = Some(pos + 4 + cl);
                }
                if expected_total.is_some_and(|t| buf.len() >= t) {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

fn extract_header(req: &str, name: &str) -> Option<String> {
    req.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim()
            .eq_ignore_ascii_case(name)
            .then(|| v.trim().to_string())
    })
}

fn write_mock_reply(stream: &mut std::net::TcpStream, reply: &MockReply) {
    let retry_hdr = reply
        .retry_after
        .as_deref()
        .map(|v| format!("Retry-After: {v}\r\n"))
        .unwrap_or_default();
    if let Some(delay) = reply.stream_delay {
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\n{}Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            reply.status, reply.reason, retry_hdr
        );
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.write_all(b"1\r\n{\r\n");
        let _ = stream.flush();
        thread::sleep(delay);
        let rest = &reply.body[1..];
        let _ = write!(stream, "{:x}\r\n{}\r\n0\r\n\r\n", rest.len(), rest);
        let _ = stream.flush();
    } else {
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\n{}Content-Length: {}\r\nConnection: close\r\n\r\n",
            reply.status,
            reply.reason,
            retry_hdr,
            reply.body.len()
        );
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.write_all(reply.body.as_bytes());
        let _ = stream.flush();
    }
}

fn make_permit(
    id: &str,
    model: &str,
    dest: &str,
    reserved: u64,
    max_out: u64,
    is_free: bool,
    policy_version: u64,
    generation: u64,
) -> SpendPermit {
    SpendPermit {
        permit_id: format!("pmt-{id}"),
        request_id: format!("req-{id}"),
        run_id: "run-1".to_string(),
        task_id: "task-1".to_string(),
        root_task_id: "root-1".to_string(),
        attempt_id: "att-1".to_string(),
        generation,
        policy_version,
        model: model.to_string(),
        destination: dest.to_string(),
        payload_digest: DIGEST_A.to_string(),
        max_output_tokens: max_out,
        max_reasoning_tokens: 0,
        reserved_tokens: reserved,
        is_free_verified_no_billing: is_free,
        issued_at_ms: 1_000,
    }
}

fn make_ledger(global_tokens: u64, global_calls: u64) -> FreeFaultBudgetLedger {
    let mut ledger = FreeFaultBudgetLedger::new(global_tokens, global_calls);
    ledger
        .register_root("root-1", global_tokens, global_calls)
        .expect("register root");
    ledger
        .register_child_task("task-1", "root-1")
        .expect("register child");
    ledger
}

fn make_creds() -> IsolatedCredentialDomain {
    let mut creds = IsolatedCredentialDomain::new();
    creds
        .register_free(
            "acct-free",
            AccountBillingClass::FreeVerifiedNoBilling,
            FAKE_FREE_TOKEN,
        )
        .expect("register free");
    creds
        .register_paid(
            "acct-paid",
            AccountBillingClass::PaidOrMetered,
            FAKE_PAID_TOKEN,
        )
        .expect("register paid");
    creds
}

fn make_cand(
    endpoint_id: &str,
    domain_id: &str,
    account_id: &str,
    model: &str,
    dest: &str,
    base_url: &str,
    billing_class: AccountBillingClass,
) -> EndpointCandidate {
    EndpointCandidate {
        endpoint_id: endpoint_id.to_string(),
        quota_domain_id: domain_id.to_string(),
        account_id: account_id.to_string(),
        model: model.to_string(),
        destination: dest.to_string(),
        base_url: base_url.to_string(),
        path: "/v1/chat/completions".to_string(),
        billing_class,
        supports_bounded_output: true,
        has_hidden_internal_loops: false,
        has_upstream_usage_query: false,
    }
}

fn make_req(
    permit: SpendPermit,
    priority: RequestPriority,
    policy: ModelSelectionPolicy,
    now_ms: u64,
) -> MitonDispatchRequest {
    MitonDispatchRequest {
        permit,
        request_body: br#"{"messages":[{"role":"user","content":"ping"}]}"#.to_vec(),
        priority,
        selection_policy: policy,
        denied_models: BTreeSet::new(),
        is_replay_of_unknown: false,
        connect_timeout: Duration::from_millis(500),
        read_timeout: Duration::from_millis(1500),
        max_background_wait_ms: 0,
        now_ms,
    }
}

#[test]
fn u02_credential_isolation_and_paid_trap_zero_hits() {
    let mut creds = IsolatedCredentialDomain::new();
    assert!(matches!(
        creds.register_free(
            "mixed-1",
            AccountBillingClass::MixedFreeAndAutoPay,
            "fake-mixed-001"
        ),
        Err(SynoeEgressError::BillingClassRejectedForFreeRoute { .. })
    ));
    assert!(matches!(
        creds.register_free("unk-1", AccountBillingClass::UnknownPricing, "fake-unk-001"),
        Err(SynoeEgressError::BillingClassRejectedForFreeRoute { .. })
    ));
    creds
        .register_free(
            "acct-free",
            AccountBillingClass::FreeVerifiedNoBilling,
            FAKE_FREE_TOKEN,
        )
        .unwrap();
    creds
        .register_paid(
            "acct-paid",
            AccountBillingClass::PaidOrMetered,
            FAKE_PAID_TOKEN,
        )
        .unwrap();

    let dbg = format!("{:?}", creds.get_free_credential("acct-free").unwrap());
    assert!(!dbg.contains(FAKE_FREE_TOKEN));
    assert!(dbg.contains("[REDACTED]"));

    let paid_trap = MockEndpoint::start(|_| MockReply::ok_usage(100, "trap"));
    let free_ep = MockEndpoint::start(|_| MockReply::ok_usage(50, "ok-free"));
    let policy = DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()]));

    // Free request when only paid trap endpoint matches -> rejected, trap hits == 0.
    let trap_only = SynoeMitonController::new(
        make_ledger(100_000, 10),
        QuotaDomainConfig::default(),
        1,
        policy.clone(),
        make_creds(),
        vec![make_cand(
            "ep-trap",
            "dom-paid",
            "acct-paid",
            "m-free",
            "dest-a",
            &paid_trap.base_url,
            AccountBillingClass::PaidOrMetered,
        )],
    );
    let err = trap_only
        .dispatch(&make_req(
            make_permit("t1", "m-free", "dest-a", 10_000, 1_000, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Auto,
            1_000,
        ))
        .unwrap_err();
    assert!(matches!(err, SynoeMitonError::NoEligibleEndpoint { .. }));
    assert_eq!(paid_trap.hits(), 0);

    // Free request with both endpoints routes strictly to free endpoint with free credential.
    let mixed = SynoeMitonController::new(
        make_ledger(100_000, 10),
        QuotaDomainConfig::default(),
        1,
        policy,
        creds,
        vec![
            make_cand(
                "ep-trap",
                "dom-paid",
                "acct-paid",
                "m-free",
                "dest-a",
                &paid_trap.base_url,
                AccountBillingClass::PaidOrMetered,
            ),
            make_cand(
                "ep-free",
                "dom-free",
                "acct-free",
                "m-free",
                "dest-a",
                &free_ep.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
        ],
    );
    let out = mixed
        .dispatch(&make_req(
            make_permit("t2", "m-free", "dest-a", 10_000, 1_000, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Auto,
            1_000,
        ))
        .unwrap();
    assert!(matches!(out, MitonDispatchOutcome::Settled { .. }));
    assert_eq!(paid_trap.hits(), 0);
    assert_eq!(free_ep.hits(), 1);
    assert_eq!(
        free_ep.seen_auth(),
        vec![format!("Bearer {FAKE_FREE_TOKEN}")]
    );
}

#[test]
fn missing_budget_duplicate_permit_and_hidden_loop_cli_zero_hits() {
    let ep = MockEndpoint::start(|_| MockReply::ok_usage(100, "r1"));
    let policy = DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()]));
    let creds = make_creds();

    // Hidden loop CLI endpoint rejected.
    let mut cli_cand = make_cand(
        "ep-cli",
        "dom-free",
        "acct-free",
        "m1",
        "dest-a",
        &ep.base_url,
        AccountBillingClass::FreeVerifiedNoBilling,
    );
    cli_cand.has_hidden_internal_loops = true;
    let ctrl_cli = SynoeMitonController::new(
        make_ledger(10_000, 5),
        QuotaDomainConfig::default(),
        1,
        policy.clone(),
        make_creds(),
        vec![cli_cand],
    );
    assert!(
        ctrl_cli
            .dispatch(&make_req(
                make_permit("c1", "m1", "dest-a", 1_000, 100, true, 1, 1),
                RequestPriority::Foreground,
                ModelSelectionPolicy::Auto,
                1_000,
            ))
            .is_err()
    );
    assert_eq!(ep.hits(), 0);

    // Direct gate checks: missing output bound, stale gen, intent persist error, duplicate permit.
    let gate = ControlledEgressGate::new(2);
    let spec = EgressEndpointSpec {
        account_id: "acct-free".to_string(),
        billing_class: AccountBillingClass::FreeVerifiedNoBilling,
        supports_bounded_output: true,
        has_hidden_internal_loops: false,
    };
    let no_bound = make_permit("p0", "m1", "dest-a", 1_000, 0, true, 1, 2);
    assert_eq!(
        gate.begin_send(&no_bound, &policy, &creds, &spec, 1_000, |_| Ok(()))
            .unwrap_err(),
        SynoeEgressError::MissingOutputBound
    );
    let stale_gen = make_permit("p1", "m1", "dest-a", 1_000, 100, true, 1, 1);
    assert!(matches!(
        gate.begin_send(&stale_gen, &policy, &creds, &spec, 1_000, |_| Ok(())),
        Err(SynoeEgressError::StaleGeneration { .. })
    ));
    let persist_fail = make_permit("p2", "m1", "dest-a", 1_000, 100, true, 1, 2);
    assert!(matches!(
        gate.begin_send(&persist_fail, &policy, &creds, &spec, 1_000, |_| Err(
            "disk full".into()
        )),
        Err(SynoeEgressError::IntentPersistFailed { .. })
    ));

    let valid = make_permit("p3", "m1", "dest-a", 1_000, 100, true, 1, 2);
    let lease = gate
        .begin_send(&valid, &policy, &creds, &spec, 1_000, |_| Ok(()))
        .expect("first permit accepted");
    let resp = send_controlled_http_once(
        &ep.base_url,
        "/v1/chat/completions",
        lease.credential().bearer_token(),
        b"{}",
        Duration::from_millis(500),
        Duration::from_millis(500),
        lease.cancel_flag(),
        1_000,
        |n| lease.record_bytes_sent(n),
    )
    .expect("first send ok");
    assert_eq!(resp.status, 200);
    lease.finish();
    assert_eq!(ep.hits(), 1);

    let mut replay = make_permit("p4", "m1", "dest-a", 1_000, 100, true, 1, 2);
    replay.permit_id = valid.permit_id.clone();
    assert!(matches!(
        gate.begin_send(&replay, &policy, &creds, &spec, 1_000, |_| Ok(())),
        Err(SynoeEgressError::PermitReplay { .. })
    ));
    assert_eq!(ep.hits(), 1);

    // Insufficient budget rejected with 0 hits.
    let small_ctrl = SynoeMitonController::new(
        make_ledger(500, 5),
        QuotaDomainConfig::default(),
        1,
        policy,
        make_creds(),
        vec![make_cand(
            "ep-1",
            "dom-free",
            "acct-free",
            "m1",
            "dest-a",
            &ep.base_url,
            AccountBillingClass::FreeVerifiedNoBilling,
        )],
    );
    assert!(matches!(
        small_ctrl.dispatch(&make_req(
            make_permit("b1", "m1", "dest-a", 1_000, 100, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Auto,
            1_000,
        )),
        Err(SynoeMitonError::Budget(
            SynoeBudgetError::InsufficientBudget { .. }
        ))
    ));
    assert_eq!(ep.hits(), 1);
}

#[test]
fn stop_at_queue_reserved_presend_and_streaming_zero_new_sends() {
    let ep = MockEndpoint::start(|_| MockReply::slow_stream(Duration::from_millis(600)));
    let policy = DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()]));
    let creds = make_creds();
    let spec = EgressEndpointSpec {
        account_id: "acct-free".to_string(),
        billing_class: AccountBillingClass::FreeVerifiedNoBilling,
        supports_bounded_output: true,
        has_hidden_internal_loops: false,
    };

    // 1. Queued stop -> 0 hits.
    let ctrl_q = SynoeMitonController::new(
        make_ledger(100_000, 10),
        QuotaDomainConfig::default(),
        1,
        policy.clone(),
        make_creds(),
        vec![make_cand(
            "ep-s",
            "dom-s",
            "acct-free",
            "m1",
            "dest-a",
            &ep.base_url,
            AccountBillingClass::FreeVerifiedNoBilling,
        )],
    );
    ctrl_q
        .enqueue_pending("q1", "dom-s", "ep-s", RequestPriority::Background, 100)
        .unwrap();
    let _ = ctrl_q.stop(2, 110, 111).unwrap();
    assert!(matches!(
        ctrl_q.dispatch(&make_req(
            make_permit("q1", "m1", "dest-a", 1_000, 100, true, 1, 1),
            RequestPriority::Background,
            ModelSelectionPolicy::Auto,
            112,
        )),
        Err(SynoeMitonError::Egress(
            SynoeEgressError::GateStopped { .. }
        ))
    ));
    assert_eq!(ep.hits(), 0);

    // 2. Post-reserve stop & 3. Pre-send stop -> 0 hits.
    let gate = ControlledEgressGate::new(1);
    let lease = gate
        .begin_send(
            &make_permit("pre1", "m1", "dest-a", 1_000, 100, true, 1, 1),
            &policy,
            &creds,
            &spec,
            200,
            |_| Ok(()),
        )
        .unwrap();
    let receipt = gate.stop(2, 210, 211).unwrap();
    assert_eq!(receipt.in_flight.len(), 1);
    assert!(matches!(
        send_controlled_http_once(
            &ep.base_url,
            "/v1/chat/completions",
            lease.credential().bearer_token(),
            b"{}",
            Duration::from_millis(500),
            Duration::from_millis(500),
            lease.cancel_flag(),
            212,
            |n| lease.record_bytes_sent(n),
        ),
        Err(ControlledHttpError::CancelledBeforeConnect { bytes_sent: 0 })
    ));
    lease.finish();
    assert!(matches!(
        gate.begin_send(
            &make_permit("after-stop", "m1", "dest-a", 1_000, 100, true, 1, 2),
            &policy,
            &creds,
            &spec,
            215,
            |_| Ok(()),
        ),
        Err(SynoeEgressError::GateStopped { .. })
    ));
    assert_eq!(gate.blocked_after_close_count(), 1);
    assert_eq!(ep.hits(), 0);

    // 4. Streaming in-flight stop -> cancels promptly, zero new sends after close.
    let gate_s = ControlledEgressGate::new(1);
    let lease_s = gate_s
        .begin_send(
            &make_permit("strm1", "m1", "dest-a", 1_000, 100, true, 1, 1),
            &policy,
            &creds,
            &spec,
            300,
            |_| Ok(()),
        )
        .unwrap();
    let url = ep.base_url.clone();
    let client = thread::spawn(move || {
        let res = send_controlled_http_once(
            &url,
            "/v1/chat/completions",
            lease_s.credential().bearer_token(),
            b"{}",
            Duration::from_millis(500),
            Duration::from_millis(2_000),
            lease_s.cancel_flag(),
            300,
            |n| lease_s.record_bytes_sent(n),
        );
        lease_s.finish();
        res
    });
    while ep.hits() == 0 {
        thread::sleep(Duration::from_millis(5));
    }
    let close_receipt = gate_s.stop_now(2).unwrap();
    let hits_at_close = ep.hits();
    assert_eq!(close_receipt.in_flight.len(), 1);
    assert!(matches!(
        client.join().unwrap(),
        Err(ControlledHttpError::CancelledInFlight { .. })
    ));
    assert!(matches!(
        gate_s.begin_send(
            &make_permit("strm2", "m1", "dest-a", 1_000, 100, true, 1, 2),
            &policy,
            &creds,
            &spec,
            350,
            |_| Ok(()),
        ),
        Err(SynoeEgressError::GateStopped { .. })
    ));
    assert_eq!(ep.hits(), hits_at_close);
}

#[test]
fn eight_threads_race_last_budget_unit_only_one_wins() {
    let ep = MockEndpoint::start(|_| MockReply::ok_usage(40_000, "race-win"));
    let qcfg = QuotaDomainConfig {
        per_domain_concurrency: 8,
        ..Default::default()
    };
    let ctrl = SynoeMitonController::new(
        make_ledger(50_000, 10),
        qcfg,
        1,
        DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()])),
        make_creds(),
        vec![make_cand(
            "ep-race",
            "dom-race",
            "acct-free",
            "m1",
            "dest-a",
            &ep.base_url,
            AccountBillingClass::FreeVerifiedNoBilling,
        )],
    );
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for i in 0..8 {
        let ctrl_c = ctrl.clone();
        let bar_c = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            bar_c.wait();
            ctrl_c.dispatch(&make_req(
                make_permit(&format!("r{i}"), "m1", "dest-a", 40_000, 1_000, true, 1, 1),
                RequestPriority::Foreground,
                ModelSelectionPolicy::Auto,
                1_000,
            ))
        }));
    }
    let mut wins = 0usize;
    let mut budget_losses = 0usize;
    for h in handles {
        match h.join().unwrap() {
            Ok(MitonDispatchOutcome::Settled { .. }) => wins += 1,
            Err(SynoeMitonError::Budget(SynoeBudgetError::InsufficientBudget { .. })) => {
                budget_losses += 1
            }
            other => panic!("unexpected race outcome: {other:?}"),
        }
    }
    assert_eq!(wins, 1);
    assert_eq!(budget_losses, 7);
    assert_eq!(ep.hits(), 1);
}

#[test]
fn http_429_freezes_shared_quota_domain_and_backoff_bounds() {
    let ep_a1 = MockEndpoint::start(|_| MockReply::status_429(Some("180")));
    let ep_a2 = MockEndpoint::start(|_| MockReply::ok_usage(10, "a2"));
    let ep_b1 = MockEndpoint::start(|_| MockReply::ok_usage(10, "b1"));
    let ctrl = SynoeMitonController::new(
        make_ledger(200_000, 20),
        QuotaDomainConfig::default(),
        1,
        DestinationPolicy::new(BTreeSet::from(["dest-a".to_string(), "dest-b".to_string()])),
        make_creds(),
        vec![
            make_cand(
                "ep-a1",
                "dom-a",
                "acct-free",
                "m-a1",
                "dest-a",
                &ep_a1.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
            make_cand(
                "ep-a2",
                "dom-a",
                "acct-free",
                "m-a2",
                "dest-a",
                &ep_a2.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
            make_cand(
                "ep-b1",
                "dom-b",
                "acct-free",
                "m-b1",
                "dest-b",
                &ep_b1.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
        ],
    );
    let out = ctrl
        .dispatch(&make_req(
            make_permit("rl1", "m-a1", "dest-a", 1_000, 100, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Locked {
                model: "m-a1".to_string(),
            },
            10_000,
        ))
        .unwrap();
    match out {
        MitonDispatchOutcome::RateLimited429 {
            retry_after_ms,
            cooldown_until_ms,
            slot_released,
            ..
        } => {
            assert_eq!(retry_after_ms, Some(180_000));
            assert_eq!(cooldown_until_ms, 190_000);
            assert!(slot_released);
        }
        other => panic!("expected 429, got {other:?}"),
    }
    assert_eq!(ctrl.quota().active_slots_for_domain("dom-a"), 0);

    // Same domain sibling endpoint is frozen until 190_000ms.
    let sibling_err = ctrl
        .dispatch(&make_req(
            make_permit("rl2", "m-a2", "dest-a", 1_000, 100, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Locked {
                model: "m-a2".to_string(),
            },
            100_000,
        ))
        .unwrap_err();
    assert!(matches!(
        sibling_err,
        SynoeMitonError::LockedModelUnavailable(info) if info.earliest_retry_at_ms == Some(190_000)
    ));
    assert_eq!(ep_a2.hits(), 0);

    // Different domain passes through immediately.
    let b_out = ctrl
        .dispatch(&make_req(
            make_permit("rl3", "m-b1", "dest-b", 1_000, 100, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Locked {
                model: "m-b1".to_string(),
            },
            100_000,
        ))
        .unwrap();
    assert!(matches!(b_out, MitonDispatchOutcome::Settled { .. }));
    assert_eq!(ep_b1.hits(), 1);

    // Without Retry-After, backoff starts at >= 5s and caps at 120s.
    let q = QuotaDomainController::new(QuotaDomainConfig::default());
    let s1 = q.record_429("dom-c", None, 1_000);
    assert!(s1.cooldown_until_ms >= 6_000 && s1.cooldown_until_ms <= 6_500);
    let mut last_delay = 0u64;
    for i in 0..8 {
        let s = q.record_429("dom-c", None, 200_000 * (i + 1));
        last_delay = s.cooldown_until_ms - (200_000 * (i + 1));
    }
    assert_eq!(last_delay, 120_000);
}

#[test]
fn http_502_circuit_breaker_and_half_open_single_probe() {
    let q = QuotaDomainController::new(QuotaDomainConfig::default());
    assert_eq!(
        q.record_502("ep-x", 1_000, false).state,
        EndpointCircuitState::Closed
    );
    assert_eq!(
        q.record_502("ep-x", 15_000, false).state,
        EndpointCircuitState::Closed
    );
    let opened = q.record_502("ep-x", 29_000, false);
    assert_eq!(opened.state, EndpointCircuitState::Open);
    assert_eq!(opened.open_until_ms, 89_000);

    // While open, blocked.
    assert!(matches!(
        q.try_acquire("dom-x", "ep-x", RequestPriority::Foreground, false, 50_000),
        Err(DomainRejection::EndpointCircuitOpen {
            earliest_retry_at_ms: 89_000,
            ..
        })
    ));

    // After 60s, replay of unknown request is forbidden.
    assert!(matches!(
        q.try_acquire("dom-x", "ep-x", RequestPriority::Foreground, true, 90_000),
        Err(DomainRejection::HalfOpenReplayForbidden { .. })
    ));

    // Only 1 authorized half-open probe admitted.
    let probe1 = q
        .try_acquire("dom-x", "ep-x", RequestPriority::Foreground, false, 90_000)
        .expect("single probe admitted");
    assert!(probe1.is_half_open_probe);
    assert!(matches!(
        q.try_acquire("dom-x", "ep-x", RequestPriority::Foreground, false, 90_000),
        Err(DomainRejection::HalfOpenProbeInFlight { .. })
    ));

    // Failed probe re-opens for another 60s.
    let reopened = q.record_502("ep-x", 90_000, probe1.is_half_open_probe);
    drop(probe1);
    assert_eq!(reopened.state, EndpointCircuitState::Open);
    assert_eq!(reopened.open_until_ms, 150_000);

    // Fresh probe succeeds -> closed.
    let probe2 = q
        .try_acquire("dom-x", "ep-x", RequestPriority::Foreground, false, 151_000)
        .expect("second probe admitted");
    q.record_success("dom-x", "ep-x", probe2.is_half_open_probe, 151_000);
    drop(probe2);
    assert_eq!(
        q.endpoint_snapshot("ep-x").unwrap().state,
        EndpointCircuitState::Closed
    );

    // 502s separated by > 30s do not open circuit.
    assert_eq!(
        q.record_502("ep-y", 0, false).state,
        EndpointCircuitState::Closed
    );
    assert_eq!(
        q.record_502("ep-y", 35_000, false).state,
        EndpointCircuitState::Closed
    );
    assert_eq!(
        q.record_502("ep-y", 70_000, false).state,
        EndpointCircuitState::Closed
    );
}

#[test]
fn u07_locked_model_never_silently_switches_fg_immediate_bg_waits() {
    let locked_ep = MockEndpoint::start(|_| MockReply::status_429(Some("1")));
    let backup_ep = MockEndpoint::start(|_| MockReply::ok_usage(10, "backup"));
    let ctrl = SynoeMitonController::new(
        make_ledger(100_000, 10),
        QuotaDomainConfig::default(),
        1,
        DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()])),
        make_creds(),
        vec![
            make_cand(
                "ep-locked",
                "dom-locked",
                "acct-free",
                "m-locked",
                "dest-a",
                &locked_ep.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
            make_cand(
                "ep-backup",
                "dom-backup",
                "acct-free",
                "m-backup",
                "dest-a",
                &backup_ep.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
        ],
    );
    let _ = ctrl
        .dispatch(&make_req(
            make_permit("l1", "m-locked", "dest-a", 1_000, 100, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Locked {
                model: "m-locked".to_string(),
            },
            1_000,
        ))
        .unwrap();

    // Foreground returns immediately with reason and earliest_retry_at_ms.
    let fg_err = ctrl
        .dispatch(&make_req(
            make_permit("l2", "m-locked", "dest-a", 1_000, 100, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Locked {
                model: "m-locked".to_string(),
            },
            1_100,
        ))
        .unwrap_err();
    match fg_err {
        SynoeMitonError::LockedModelUnavailable(info) => {
            assert_eq!(info.model, "m-locked");
            assert_eq!(info.earliest_retry_at_ms, Some(2_000));
            assert!(!info.available_actions.is_empty());
        }
        other => panic!("expected LockedModelUnavailable, got {other:?}"),
    }

    // Background waits up to its bound, then still refuses to switch to backup.
    let mut bg_req = make_req(
        make_permit("l3", "m-locked", "dest-a", 1_000, 100, true, 1, 1),
        RequestPriority::Background,
        ModelSelectionPolicy::Locked {
            model: "m-locked".to_string(),
        },
        1_100,
    );
    bg_req.max_background_wait_ms = 60;
    let start = std::time::Instant::now();
    let bg_err = ctrl.dispatch(&bg_req).unwrap_err();
    assert!(start.elapsed() >= Duration::from_millis(50));
    assert!(matches!(bg_err, SynoeMitonError::LockedModelUnavailable(_)));
    assert_eq!(backup_ep.hits(), 0);
}

#[test]
fn l05_complete_accounting_example_over_real_502_endpoint() {
    let ep = MockEndpoint::start(|_| MockReply::status_502());
    let ctrl = SynoeMitonController::new(
        make_ledger(200_000, 10),
        QuotaDomainConfig::default(),
        1,
        DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()])),
        make_creds(),
        vec![make_cand(
            "ep-l05",
            "dom-l05",
            "acct-free",
            "m-free",
            "dest-a",
            &ep.base_url,
            AccountBillingClass::FreeVerifiedNoBilling,
        )],
    );

    // 3 independent free requests (60k each) hitting real 502 endpoint.
    for i in 1..=3 {
        let out = ctrl
            .dispatch(&make_req(
                make_permit(
                    &format!("l05-{i}"),
                    "m-free",
                    "dest-a",
                    60_000,
                    10_000,
                    true,
                    1,
                    1,
                ),
                RequestPriority::Foreground,
                ModelSelectionPolicy::Auto,
                1_000 + i * 1_000,
            ))
            .unwrap();
        assert!(matches!(
            out,
            MitonDispatchOutcome::UnknownConservativeFree {
                upper_bound_tokens: 60_000,
                status: Some(502),
                slot_released: true,
                ..
            }
        ));
    }
    assert_eq!(ep.hits(), 3);
    assert_eq!(ctrl.snapshot_ledger().available_tokens_global(), 20_000);
    assert_eq!(ctrl.quota().active_slots_for_domain("dom-l05"), 0);

    // 4th request (30k) rejected before hitting endpoint.
    let fourth = ctrl.dispatch(&make_req(
        make_permit("l05-4", "m-free", "dest-a", 30_000, 5_000, true, 1, 1),
        RequestPriority::Foreground,
        ModelSelectionPolicy::Auto,
        5_000,
    ));
    assert!(matches!(
        fourth,
        Err(SynoeMitonError::Budget(
            SynoeBudgetError::InsufficientBudget { .. }
        ))
    ));
    assert_eq!(ep.hits(), 3);

    // Late real receipt of 10k for request 1 restores 50k -> 70k remaining.
    let r1 = ctrl
        .reconcile_receipt("req-l05-1", "rcpt-late-1", 10_000)
        .unwrap();
    assert!(matches!(
        r1,
        ReconcileOutcome::Applied {
            actual_tokens: 10_000,
            restored_tokens: 50_000,
            root_available_tokens: 70_000,
            global_available_tokens: 70_000,
            ..
        }
    ));

    // Replaying the exact same receipt is idempotent -> still 70k remaining.
    let dup = ctrl
        .reconcile_receipt("req-l05-1", "rcpt-late-1", 10_000)
        .unwrap();
    assert!(matches!(
        dup,
        ReconcileOutcome::DuplicateIgnored {
            root_available_tokens: 70_000,
            global_available_tokens: 70_000,
            ..
        }
    ));
    assert_eq!(ctrl.quota().active_slots_for_domain("dom-l05"), 0);
}

#[test]
fn u05_destination_tightening_blocks_cross_model_egress() {
    let ep_a = MockEndpoint::start(|_| MockReply::ok_usage(10, "a"));
    let ep_b = MockEndpoint::start(|_| MockReply::ok_usage(10, "b"));
    let ctrl = SynoeMitonController::new(
        make_ledger(100_000, 10),
        QuotaDomainConfig::default(),
        1,
        DestinationPolicy::new(BTreeSet::from(["dest-a".to_string(), "dest-b".to_string()])),
        make_creds(),
        vec![
            make_cand(
                "ep-a",
                "dom-a",
                "acct-free",
                "m-a",
                "dest-a",
                &ep_a.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
            make_cand(
                "ep-b",
                "dom-b",
                "acct-free",
                "m-b",
                "dest-b",
                &ep_b.base_url,
                AccountBillingClass::FreeVerifiedNoBilling,
            ),
        ],
    );
    assert!(
        ctrl.tighten_destination_policy(&BTreeSet::from(["dest-a".to_string()]))
            .unwrap()
    );
    let snap = ctrl.snapshot_destination_policy();
    assert_eq!(snap.policy_version, 2);

    // Attempt widening rejected.
    let widened = DestinationPolicy {
        policy_version: 3,
        allowed_destinations: BTreeSet::from(["dest-a".to_string(), "dest-b".to_string()]),
    };
    assert!(snap.assert_not_widened(&widened).is_err());

    // Old policy_version rejected; new policy_version targeting tightened-out dest-b rejected.
    assert!(matches!(
        ctrl.dispatch(&make_req(
            make_permit("d1", "m-b", "dest-b", 1_000, 100, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Auto,
            1_000,
        )),
        Err(SynoeMitonError::Egress(
            SynoeEgressError::PolicyVersionMismatch { .. }
        ))
    ));
    assert!(matches!(
        ctrl.dispatch(&make_req(
            make_permit("d2", "m-b", "dest-b", 1_000, 100, true, 2, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Auto,
            1_000,
        )),
        Err(SynoeMitonError::DestinationDenied { .. })
    ));
    assert_eq!(ep_b.hits(), 0);
}

#[test]
fn zero_byte_connect_failure_reconnects_once_and_502_never_retries() {
    let unused_port = {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dead_url = format!("http://127.0.0.1:{unused_port}");
    let ctrl = SynoeMitonController::new(
        make_ledger(50_000, 10),
        QuotaDomainConfig::default(),
        1,
        DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()])),
        make_creds(),
        vec![make_cand(
            "ep-dead",
            "dom-dead",
            "acct-free",
            "m1",
            "dest-a",
            &dead_url,
            AccountBillingClass::FreeVerifiedNoBilling,
        )],
    );
    let out = ctrl
        .dispatch(&make_req(
            make_permit("zc1", "m1", "dest-a", 10_000, 1_000, true, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Auto,
            1_000,
        ))
        .unwrap();
    assert!(matches!(
        out,
        MitonDispatchOutcome::ReleasedProvenUnsent {
            slot_released: true,
            ..
        }
    ));
    assert_eq!(ctrl.egress().reconnect_events().len(), 1);
    assert_eq!(ctrl.egress().reconnect_events()[0].permit_id, "pmt-zc1");
    assert_eq!(ctrl.snapshot_ledger().available_tokens_global(), 50_000);

    // 502 after bytes sent must NEVER retry.
    let ep_502 = MockEndpoint::start(|_| MockReply::status_502());
    let gate = ControlledEgressGate::new(1);
    let policy = DestinationPolicy::new(BTreeSet::from(["dest-a".to_string()]));
    let creds = make_creds();
    let spec = EgressEndpointSpec {
        account_id: "acct-free".to_string(),
        billing_class: AccountBillingClass::FreeVerifiedNoBilling,
        supports_bounded_output: true,
        has_hidden_internal_loops: false,
    };
    let lease = gate
        .begin_send(
            &make_permit("nr1", "m1", "dest-a", 1_000, 100, true, 1, 1),
            &policy,
            &creds,
            &spec,
            1_000,
            |_| Ok(()),
        )
        .unwrap();
    let (res, reconnects) = send_controlled_http_with_zero_byte_reconnect(
        &gate,
        &lease,
        &ep_502.base_url,
        "/v1/chat/completions",
        b"{}",
        Duration::from_millis(500),
        Duration::from_millis(500),
        1_000,
    );
    lease.finish();
    assert_eq!(res.unwrap().status, 502);
    assert_eq!(reconnects, 0);
    assert_eq!(ep_502.hits(), 1);
}

#[test]
fn u01_paid_unknown_usage_stays_held_across_restart() {
    let ep = MockEndpoint::start(|_| MockReply::status_502());
    let ctrl = SynoeMitonController::new(
        make_ledger(100_000, 10),
        QuotaDomainConfig::default(),
        1,
        DestinationPolicy::new(BTreeSet::from(["dest-paid".to_string()])),
        make_creds(),
        vec![make_cand(
            "ep-paid",
            "dom-paid",
            "acct-paid",
            "m-paid",
            "dest-paid",
            &ep.base_url,
            AccountBillingClass::PaidOrMetered,
        )],
    );
    let out = ctrl
        .dispatch(&make_req(
            make_permit("u01-1", "m-paid", "dest-paid", 40_000, 5_000, false, 1, 1),
            RequestPriority::Foreground,
            ModelSelectionPolicy::Auto,
            1_000,
        ))
        .unwrap();
    assert!(matches!(
        out,
        MitonDispatchOutcome::UnknownHeldPaid {
            held_tokens: 40_000,
            slot_released: true,
            ..
        }
    ));
    assert_eq!(ctrl.quota().active_slots_for_domain("dom-paid"), 0);
    assert_eq!(ctrl.snapshot_ledger().available_tokens_global(), 60_000);

    // Simulate persistence & restart far in the future.
    let saved = serde_json::to_string(&ctrl.snapshot_ledger()).unwrap();
    let restored: FreeFaultBudgetLedger = serde_json::from_str(&saved).unwrap();
    assert!(matches!(
        restored.requests.get("req-u01-1").unwrap().state,
        LedgerRequestState::UnknownHeldPaid {
            held_tokens: 40_000,
            ..
        }
    ));
    let restarted = SynoeMitonController::new(
        restored,
        QuotaDomainConfig::default(),
        2,
        DestinationPolicy::new(BTreeSet::from(["dest-paid".to_string()])),
        make_creds(),
        vec![make_cand(
            "ep-paid",
            "dom-paid",
            "acct-paid",
            "m-paid",
            "dest-paid",
            &ep.base_url,
            AccountBillingClass::PaidOrMetered,
        )],
    );
    assert_eq!(
        restarted.snapshot_ledger().available_tokens_global(),
        60_000
    );
    let blocked = restarted.dispatch(&make_req(
        make_permit("u01-2", "m-paid", "dest-paid", 70_000, 5_000, false, 1, 2),
        RequestPriority::Foreground,
        ModelSelectionPolicy::Auto,
        999_999_999,
    ));
    assert!(matches!(
        blocked,
        Err(SynoeMitonError::Budget(
            SynoeBudgetError::InsufficientBudget { .. }
        ))
    ));
    assert_eq!(ep.hits(), 1);
}

#[test]
fn queue_backpressure_foreground_priority_and_background_cap() {
    use axon_pool_scheduler::synoe_quota_domain::PendingRequest;

    let q = QuotaDomainController::new(QuotaDomainConfig::default());
    // Default max_pending_queue = 32.
    for i in 0..32 {
        let prio = if i == 31 {
            RequestPriority::Foreground
        } else {
            RequestPriority::Background
        };
        q.enqueue_pending(PendingRequest {
            request_id: format!("p-{i}"),
            quota_domain_id: "dom-q".to_string(),
            endpoint_id: "ep-q".to_string(),
            priority: prio,
            enqueued_at_ms: i as u64,
        })
        .unwrap();
    }
    assert!(matches!(
        q.enqueue_pending(PendingRequest {
            request_id: "p-overflow".to_string(),
            quota_domain_id: "dom-q".to_string(),
            endpoint_id: "ep-q".to_string(),
            priority: RequestPriority::Foreground,
            enqueued_at_ms: 99,
        }),
        Err(DomainRejection::QueueFull {
            pending: 32,
            limit: 32
        })
    ));
    // Foreground jumps ahead of earlier Background entries.
    assert_eq!(q.pop_next_pending().unwrap().request_id, "p-31");
    assert_eq!(q.pop_next_pending().unwrap().request_id, "p-0");

    // Global background cap defaults to 2 across domains.
    let b1 = q
        .try_acquire("dom-1", "ep-1", RequestPriority::Background, false, 1_000)
        .unwrap();
    let b2 = q
        .try_acquire("dom-2", "ep-2", RequestPriority::Background, false, 1_000)
        .unwrap();
    assert!(matches!(
        q.try_acquire("dom-3", "ep-3", RequestPriority::Background, false, 1_000),
        Err(DomainRejection::BackgroundCapReached {
            active: 2,
            limit: 2
        })
    ));
    // Foreground on dom-3 still proceeds.
    let fg = q
        .try_acquire("dom-3", "ep-3", RequestPriority::Foreground, false, 1_000)
        .unwrap();
    drop(fg);
    drop(b1);
    drop(b2);
    assert_eq!(q.active_background_slots(), 0);
}
