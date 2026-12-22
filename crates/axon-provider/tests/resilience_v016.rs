//! Resilience tests for loopback HTTP/SSE UTF-8 chunking, backpressure, and circuit breaker
//! (`v0.1.6`).

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use axon_provider::{
    BackpressureLimiter, CircuitBreaker, CircuitState, CostVisibility, GuardedProvider,
    LegacyAdapterConfig, LegacyAxonAdapter, Provider, ProviderError, ProviderRequest,
};

fn spawn_raw_server<F>(handler: F) -> (String, thread::JoinHandle<()>)
where
    F: FnOnce(std::net::TcpStream) + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        handler(stream);
    });
    (format!("http://{addr}"), handle)
}

fn make_chunked_sse(bytes: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for piece in bytes.chunks(chunk_size.max(1)) {
        out.extend_from_slice(format!("{:x}\r\n", piece.len()).as_bytes());
        out.extend_from_slice(piece);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"0\r\n\r\n");
    out
}

#[test]
fn v016_sse_handles_one_byte_utf8_chunk_splits_losslessly() {
    let sse_body = concat!(
        "data: {\"id\":\"c1\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你好\"}}]}\n\n",
        "data: {\"id\":\"c2\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"🚀世界\"}}]}\n\n",
        "data: [DONE]\n\n"
    );
    let chunked = make_chunked_sse(sse_body.as_bytes(), 1);
    let (url, srv) = spawn_raw_server(move |mut s| {
        let mut buf = [0u8; 4096];
        let _ = s.read(&mut buf);
        s.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
        s.write_all(&chunked).unwrap();
    });

    let client = LegacyAxonAdapter::new_mock_protocol_client(url);
    let mut req = ProviderRequest::simple("req-utf8", "mock", "hi");
    req.stream = true;
    let cancel = AtomicBool::new(false);
    let resp = client.invoke(&req, &cancel, &mut |_| {}).unwrap();
    srv.join().unwrap();

    assert_eq!(resp.text, "你好🚀世界");
    assert!(!resp.usage.usage_known);
    assert!(matches!(resp.usage.cost, CostVisibility::Unknown { .. }));
}

#[test]
fn v016_mid_stream_disconnect_fails_truncated_and_releases_permit() {
    let (url, srv) = spawn_raw_server(|mut s| {
        let mut buf = [0u8; 4096];
        let _ = s.read(&mut buf);
        s.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
              data: {\"id\":\"c1\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"half\"}}]}\n\n",
        )
        .unwrap();
        // Close immediately without data: [DONE]
    });

    let limiter = Arc::new(BackpressureLimiter::new(1));
    let breaker = Arc::new(CircuitBreaker::new(3, 100));
    let guarded = GuardedProvider::new(
        LegacyAxonAdapter::new_mock_protocol_client(url),
        limiter.clone(),
        breaker.clone(),
    );
    let mut req = ProviderRequest::simple("req-trunc", "mock", "hi");
    req.stream = true;
    let cancel = AtomicBool::new(false);
    let err = guarded.invoke(&req, &cancel, &mut |_| {}).unwrap_err();
    srv.join().unwrap();

    assert!(matches!(
        err,
        ProviderError::StreamTruncated {
            chunks_received: 1,
            partial_text_len: 4
        }
    ));
    assert_eq!(limiter.in_flight(), 0);
    assert_eq!(breaker.consecutive_failures(), 1);
}

#[test]
fn v016_cancel_in_flight_returns_cancelled_and_releases_permit() {
    let (url, srv) = spawn_raw_server(|mut s| {
        let mut buf = [0u8; 4096];
        let _ = s.read(&mut buf);
        thread::sleep(Duration::from_millis(250));
        let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
    });

    let limiter = Arc::new(BackpressureLimiter::new(1));
    let breaker = Arc::new(CircuitBreaker::new(1, 100));
    let guarded = Arc::new(GuardedProvider::new(
        LegacyAxonAdapter::new_mock_protocol_client(url),
        limiter.clone(),
        breaker.clone(),
    ));
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_t = cancel.clone();
    let trigger = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        cancel_t.store(true, Ordering::Release);
    });

    let mut req = ProviderRequest::simple("req-cancel", "mock", "hi");
    req.timeout_ms = 2_000;
    let err = guarded.invoke(&req, &cancel, &mut |_| {}).unwrap_err();
    trigger.join().unwrap();
    let _ = srv.join();

    assert!(matches!(err, ProviderError::Cancelled));
    assert_eq!(limiter.in_flight(), 0);
    // Caller-initiated cancel must NOT trip the circuit breaker.
    assert_eq!(breaker.state(), CircuitState::Closed);
}

#[test]
fn v016_duplicate_sse_chunks_dedup_and_missing_usage_stays_unknown() {
    let sse = concat!(
        "data: {\"id\":\"dup1\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"abc\"}}]}\n\n",
        "data: {\"id\":\"dup1\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"abc\"}}]}\n\n",
        "data: {\"id\":\"u1\",\"model\":\"mock\",\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15},\"choices\":[{\"index\":0,\"delta\":{\"content\":\"def\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    let (url, srv) = spawn_raw_server(move |mut s| {
        let mut buf = [0u8; 4096];
        let _ = s.read(&mut buf);
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            sse.len(),
            sse
        );
        s.write_all(resp.as_bytes()).unwrap();
    });

    let client = LegacyAxonAdapter::new_mock_protocol_client(url);
    let mut req = ProviderRequest::simple("req-dup", "mock", "hi");
    req.stream = true;
    let resp = client
        .invoke(&req, &AtomicBool::new(false), &mut |_| {})
        .unwrap();
    srv.join().unwrap();

    assert_eq!(resp.text, "abcdef");
    assert_eq!(resp.deduplicated_chunks, 1);
    assert!(resp.usage.usage_known);
    assert_eq!(resp.usage.total_tokens, Some(15));
    // Billing cost was omitted -> MUST stay Unknown, never coerced to 0!
    assert!(matches!(resp.usage.cost, CostVisibility::Unknown { .. }));
}

#[test]
fn v016_backpressure_serializes_and_circuit_breaker_cycles_closed_open_half_open_closed() {
    assert!(!LegacyAdapterConfig::default().enabled);
    assert!(!LegacyAdapterConfig::default().allow_paid_fallback);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let active_now = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let req_idx = Arc::new(AtomicUsize::new(0));

    let a_srv = active_now.clone();
    let m_srv = max_seen.clone();
    let idx_srv = req_idx.clone();
    let srv = thread::spawn(move || {
        // Serve 4 requests: first 2 succeed slowly (checking concurrency=1),
        // next 1 fails with 503 (trips breaker threshold=1), final probe succeeds (closes breaker).
        for _ in 0..4 {
            let (mut s, _) = listener.accept().unwrap();
            let cur = a_srv.fetch_add(1, Ordering::AcqRel) + 1;
            m_srv.fetch_max(cur, Ordering::AcqRel);
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let n = idx_srv.fetch_add(1, Ordering::AcqRel);
            if n < 2 {
                thread::sleep(Duration::from_millis(80));
                let body = r#"{"id":"ok","model":"m","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                s.write_all(resp.as_bytes()).unwrap();
            } else if n == 2 {
                let body = "upstream busy";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                s.write_all(resp.as_bytes()).unwrap();
            } else {
                let body = r#"{"id":"probe","model":"m","choices":[{"message":{"role":"assistant","content":"recovered"},"finish_reason":"stop"}]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                s.write_all(resp.as_bytes()).unwrap();
            }
            a_srv.fetch_sub(1, Ordering::AcqRel);
        }
    });

    let limiter = Arc::new(BackpressureLimiter::new(1));
    let breaker = Arc::new(CircuitBreaker::new(1, 80));
    let guarded = Arc::new(GuardedProvider::new(
        LegacyAxonAdapter::new_mock_protocol_client(format!("http://{addr}")),
        limiter.clone(),
        breaker.clone(),
    ));

    let g1 = guarded.clone();
    let g2 = guarded.clone();
    let t1 = thread::spawn(move || {
        g1.invoke(
            &ProviderRequest::simple("r1", "m", "p"),
            &AtomicBool::new(false),
            &mut |_| {},
        )
    });
    let t2 = thread::spawn(move || {
        g2.invoke(
            &ProviderRequest::simple("r2", "m", "p"),
            &AtomicBool::new(false),
            &mut |_| {},
        )
    });
    assert!(t1.join().unwrap().is_ok());
    assert!(t2.join().unwrap().is_ok());
    assert_eq!(max_seen.load(Ordering::Acquire), 1);
    assert_eq!(limiter.in_flight(), 0);
    assert_eq!(breaker.state(), CircuitState::Closed);

    // 503 trips breaker -> Open.
    let err503 = guarded
        .invoke(
            &ProviderRequest::simple("r3", "m", "p"),
            &AtomicBool::new(false),
            &mut |_| {},
        )
        .unwrap_err();
    assert!(matches!(
        err503,
        ProviderError::HttpStatus { status: 503, .. }
    ));
    assert_eq!(breaker.state(), CircuitState::Open);

    // Immediately calling again short-circuits with CircuitOpen.
    let fast_fail = guarded
        .invoke(
            &ProviderRequest::simple("r4", "m", "p"),
            &AtomicBool::new(false),
            &mut |_| {},
        )
        .unwrap_err();
    assert!(matches!(fast_fail, ProviderError::CircuitOpen { .. }));

    // After open_duration_ms elapses -> HalfOpen -> probe succeeds -> Closed.
    thread::sleep(Duration::from_millis(100));
    assert_eq!(breaker.state(), CircuitState::HalfOpen);
    let ok_probe = guarded
        .invoke(
            &ProviderRequest::simple("r5", "m", "p"),
            &AtomicBool::new(false),
            &mut |_| {},
        )
        .unwrap();
    assert_eq!(ok_probe.text, "recovered");
    assert_eq!(breaker.state(), CircuitState::Closed);

    srv.join().unwrap();
}
