//! Real loopback HTTP/1.1 + SSE protocol tests covering default-disabled guard,
//! paid-tier block, JSON, SSE streaming, mid-stream cancel, timeout, truncated disconnect,
//! duplicate chunk deduplication, missing usage (`unknown`), and offline replay.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use axon_provider::{
    CostVisibility, LegacyAdapterConfig, LegacyAxonAdapter, OfflineReplayProvider, Provider,
    ProviderError, ProviderRequest, ProviderSourceKind, RecordedExchange, StreamEvent,
};

fn spawn_mock_server<F>(handler: F) -> (String, thread::JoinHandle<()>)
where
    F: FnOnce(std::net::TcpStream) + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            {
                let mut reader = BufReader::new(&stream);
                let mut content_len = 0usize;
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 {
                    let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = trimmed.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                    line.clear();
                }
                if content_len > 0 {
                    let mut body = vec![0u8; content_len];
                    let _ = reader.read_exact(&mut body);
                }
            }
            handler(stream);
        }
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn legacy_adapter_is_disabled_by_default_and_blocks_paid_tiers() {
    let default_adapter = LegacyAxonAdapter::default();
    assert!(!default_adapter.config().enabled);
    assert!(!default_adapter.config().allow_paid_fallback);
    let cancel = AtomicBool::new(false);
    let req = ProviderRequest::simple("r1", "axon/free", "hello");
    let err = default_adapter
        .invoke(&req, &cancel, &mut |_| {})
        .unwrap_err();
    assert_eq!(err, ProviderError::AdapterDisabled);

    // Ensure Debug output redacts API keys.
    let cfg = LegacyAdapterConfig {
        api_key: Some("super-secret-value-xyz".into()),
        ..LegacyAdapterConfig::default()
    };
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("super-secret-value-xyz"));
    assert!(dbg.contains("<redacted>"));

    // Paid tier forbidden when allow_paid_fallback == false.
    let adapter = LegacyAxonAdapter::new_mock_protocol_client("http://127.0.0.1:1");
    let mut paid_req = ProviderRequest::simple("r2", "axon/advisor", "hello");
    paid_req.max_cost_tier = "paid_high".into();
    let err = adapter.invoke(&paid_req, &cancel, &mut |_| {}).unwrap_err();
    assert!(matches!(err, ProviderError::PaidTierForbidden { .. }));
}

#[test]
fn json_ok_with_usage_and_offline_replay_match() {
    let body = r#"{
        "id": "chatcmpl_1",
        "model": "mock-model",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok-json"}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 12, "completion_tokens": 4, "total_tokens": 16}
    }"#;
    let (url, h) = spawn_mock_server(move |mut s| {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = s.write_all(resp.as_bytes());
    });
    let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
    let req = ProviderRequest::simple("req-json", "axon/free", "ping");
    let resp = adapter
        .invoke(&req, &AtomicBool::new(false), &mut |_| {})
        .unwrap();
    h.join().unwrap();

    assert_eq!(resp.source_kind, ProviderSourceKind::Mock);
    assert_eq!(resp.text, "ok-json");
    assert!(resp.usage.usage_known);
    assert_eq!(resp.usage.total_tokens, Some(16));
    assert!(matches!(resp.usage.cost, CostVisibility::Unknown { .. }));

    // Offline replay returns exact recorded mock response with zero network calls.
    let rec = RecordedExchange::from_outcome(&req, Ok(resp.clone()));
    let replay = OfflineReplayProvider::new(vec![rec]);
    let replayed = replay
        .invoke(&req, &AtomicBool::new(false), &mut |_| {})
        .unwrap();
    assert_eq!(replayed, resp);
    assert_eq!(replayed.source_kind, ProviderSourceKind::Mock);
}

#[test]
fn sse_stream_ok_and_duplicate_chunk_deduplication() {
    let sse = concat!(
        "data: {\"id\":\"c1\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hel\"}}]}\n\n",
        "data: {\"id\":\"c2\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo \"}}]}\n\n",
        "data: {\"id\":\"c2\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo \"}}]}\n\n",
        "data: {\"id\":\"c3\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\n",
        "data: [DONE]\n\n"
    );
    let (url, h) = spawn_mock_server(move |mut s| {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{}",
            sse
        );
        let _ = s.write_all(resp.as_bytes());
    });
    let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
    let mut req = ProviderRequest::simple("req-sse", "axon/free", "stream");
    req.stream = true;
    let mut deltas = Vec::new();
    let resp = adapter
        .invoke(&req, &AtomicBool::new(false), &mut |ev| {
            if let StreamEvent::Delta { text, .. } = ev {
                deltas.push(text.clone());
            }
        })
        .unwrap();
    h.join().unwrap();

    assert_eq!(resp.source_kind, ProviderSourceKind::Mock);
    assert_eq!(resp.text, "Hello world");
    assert_eq!(deltas, vec!["Hel", "lo ", "world"]);
    assert_eq!(resp.deduplicated_chunks, 1);
    assert_eq!(resp.usage.total_tokens, Some(8));
}

#[test]
fn sse_mid_stream_cancellation() {
    let (url, h) = spawn_mock_server(|mut s| {
        let hdr = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
        let _ = s.write_all(hdr.as_bytes());
        for i in 0..20 {
            let frame = format!(
                "data: {{\"id\":\"s{i}\",\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"x\"}}}}]}}\n\n"
            );
            if s.write_all(frame.as_bytes()).is_err() {
                break;
            }
            let _ = s.flush();
            thread::sleep(Duration::from_millis(60));
        }
    });
    let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
    let mut req = ProviderRequest::simple("req-cancel", "axon/free", "slow");
    req.stream = true;
    req.timeout_ms = 5_000;
    let cancel = Arc::new(AtomicBool::new(false));
    let c2 = Arc::clone(&cancel);
    let err = adapter
        .invoke(&req, &cancel, &mut |ev| {
            if matches!(ev, StreamEvent::Delta { .. }) {
                c2.store(true, Ordering::Release);
            }
        })
        .unwrap_err();
    let _ = h.join();
    assert_eq!(err, ProviderError::Cancelled);
}

#[test]
fn request_timeout_is_reported() {
    let (url, h) = spawn_mock_server(|_s| {
        thread::sleep(Duration::from_millis(600));
    });
    let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
    let mut req = ProviderRequest::simple("req-timeout", "axon/free", "stall");
    req.timeout_ms = 120;
    let err = adapter
        .invoke(&req, &AtomicBool::new(false), &mut |_| {})
        .unwrap_err();
    let _ = h.join();
    assert_eq!(err, ProviderError::Timeout);
}

#[test]
fn sse_truncated_disconnect_fails_explicitly() {
    let sse = concat!(
        "data: {\"id\":\"t1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"part1\"}}]}\n\n",
        "data: {\"id\":\"t2\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"part2\"}}]}\n\n"
    );
    let (url, h) = spawn_mock_server(move |mut s| {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{}",
            sse
        );
        let _ = s.write_all(resp.as_bytes());
        let _ = s.flush();
        let _ = s.shutdown(Shutdown::Write);
    });
    let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
    let mut req = ProviderRequest::simple("req-trunc", "axon/free", "cut");
    req.stream = true;
    let err = adapter
        .invoke(&req, &AtomicBool::new(false), &mut |_| {})
        .unwrap_err();
    h.join().unwrap();
    assert_eq!(
        err,
        ProviderError::StreamTruncated {
            chunks_received: 2,
            partial_text_len: 10
        }
    );
}

#[test]
fn missing_usage_is_never_coerced_to_zero_cost() {
    let body = r#"{
        "id": "chatcmpl_nousage",
        "model": "mock-model",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}]
    }"#;
    let (url, h) = spawn_mock_server(move |mut s| {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = s.write_all(resp.as_bytes());
    });
    let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
    let req = ProviderRequest::simple("req-nousage", "axon/free", "hi");
    let resp = adapter
        .invoke(&req, &AtomicBool::new(false), &mut |_| {})
        .unwrap();
    h.join().unwrap();

    assert!(!resp.usage.usage_known);
    assert_eq!(resp.usage.total_tokens, None);
    assert!(matches!(resp.usage.cost, CostVisibility::Unknown { .. }));
}

#[test]
fn invalid_usage_cost_fields_stay_unknown_in_json_and_sse() {
    for usage in [
        r#"{"prompt_tokens":5,"completion_tokens":5,"total_tokens":10,"cost_unit":"","cost_amount":1}"#,
        r#"{"prompt_tokens":5,"completion_tokens":5,"total_tokens":10,"cost_unit":"   ","cost_amount":8}"#,
        r#"{"prompt_tokens":5,"completion_tokens":5,"total_tokens":10,"cost_unit":"offline_logical_units","cost_amount":-1}"#,
        r#"{"prompt_tokens":5,"completion_tokens":5,"total_tokens":10,"cost_unit":"offline_logical_units","cost_amount":"8"}"#,
        r#"{"cost_unit":"","cost_amount":1}"#,
    ] {
        let body = format!(
            r#"{{"id":"c-bad","model":"mock","choices":[{{"index":0,"message":{{"role":"assistant","content":"ok"}},"finish_reason":"stop"}}],"usage":{usage}}}"#
        );
        let (url, h) = spawn_mock_server(move |mut s| {
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = s.write_all(resp.as_bytes());
        });
        let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
        let req = ProviderRequest::simple("req-bad-usage", "axon/free", "hi");
        let resp = adapter
            .invoke(&req, &AtomicBool::new(false), &mut |_| {})
            .unwrap();
        h.join().unwrap();
        assert!(
            matches!(resp.usage.cost, CostVisibility::Unknown { .. }),
            "usage={usage} got={:?}",
            resp.usage.cost
        );
    }

    let sse = concat!(
        "data: {\"id\":\"s1\",\"model\":\"mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5,\"cost_unit\":\"\",\"cost_amount\":1}}\n\n",
        "data: [DONE]\n\n"
    );
    let (url, h) = spawn_mock_server(move |mut s| {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{}",
            sse
        );
        let _ = s.write_all(resp.as_bytes());
    });
    let adapter = LegacyAxonAdapter::new_mock_protocol_client(url);
    let mut req = ProviderRequest::simple("req-sse-bad-unit", "axon/free", "stream");
    req.stream = true;
    let resp = adapter
        .invoke(&req, &AtomicBool::new(false), &mut |_| {})
        .unwrap();
    h.join().unwrap();
    assert!(matches!(resp.usage.cost, CostVisibility::Unknown { .. }));
}
