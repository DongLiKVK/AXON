use super::*;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

#[test]
fn write_http_request_keeps_handshake_timeout_then_arms_50ms_poll() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let req_text = "GET / HTTP/1.1\r\n\r\n";

    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = vec![0u8; req_text.len()];
        stream.read_exact(&mut buf).unwrap();
        buf
    });

    let client = TcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut t = Transport::Plain(client);

    write_http_request(&mut t, req_text, b"").unwrap();

    let server_read = server.join().unwrap();
    assert_eq!(server_read, req_text.as_bytes());
    let Transport::Plain(sock) = t else {
        panic!("expected plain transport");
    };
    assert_eq!(
        sock.read_timeout().unwrap(),
        Some(Duration::from_millis(50))
    );
}

fn spawn_delayed_mock_server(responses: Vec<&'static str>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        for body in responses {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            let mut req_buf = [0u8; 4096];
            let _ = stream.read(&mut req_buf);
            thread::sleep(Duration::from_millis(120));
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).unwrap();
            stream.flush().unwrap();
        }
    });
    (format!("http://{addr}/v1"), handle)
}

#[test]
fn get_and_post_accept_server_delay_over_50ms() {
    let models_body = r#"{"data":[{"id":"relay-model-1"}]}"#;
    let chat_body = r#"{"id":"chatcmpl-1","model":"relay-model-1","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#;
    let (base_url, server) = spawn_delayed_mock_server(vec![models_body, chat_body]);
    let headers = BTreeMap::new();
    let cancel = AtomicBool::new(false);

    let models =
        fetch_openai_models(&base_url, None, &headers, true, 2000, &cancel).unwrap();
    assert_eq!(models.models, vec!["relay-model-1"]);

    let messages = vec![ChatMessage {
        role: "user".to_string(),
        content: "ping".to_string(),
    }];
    let chat = post_openai_chat(
        &base_url,
        None,
        &headers,
        "relay-model-1",
        &messages,
        Some(16),
        2000,
        &cancel,
    )
    .unwrap();
    assert_eq!(chat.text, "ok");

    server.join().unwrap();
}


#[test]
fn open_connected_transport_retries_tls_handshake_drop_before_write() {
    use std::sync::atomic::AtomicUsize;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let accepts = std::sync::Arc::new(AtomicUsize::new(0));
    let accepts_bg = std::sync::Arc::clone(&accepts);

    let server = thread::spawn(move || {
        for _ in 0..3 {
            if let Ok((stream, _)) = listener.accept() {
                accepts_bg.fetch_add(1, Ordering::SeqCst);
                drop(stream);
            }
        }
    });

    let cancel = AtomicBool::new(false);
    let deadline = Instant::now() + Duration::from_secs(6);
    let res = open_connected_transport(
        &[addr],
        "localhost",
        true,
        "localhost",
        deadline,
        &cancel,
    );
    assert!(res.is_err(), "expected TLS handshake failure against closing peer");
    server.join().unwrap();
    assert!(
        accepts.load(Ordering::SeqCst) >= 2,
        "expected pre-write TLS handshake retry to reconnect at least once, got {}",
        accepts.load(Ordering::SeqCst)
    );
}

#[test]
fn post_openai_chat_with_stream_parses_chunked_sse_with_reasoning_and_usage() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
        let mut req_bytes = Vec::new();
        let mut req_buf = [0u8; 4096];
        let mut expected_total: Option<usize> = None;
        while expected_total.map_or(true, |total| req_bytes.len() < total) {
            let n = stream.read(&mut req_buf).unwrap();
            if n == 0 {
                break;
            }
            req_bytes.extend_from_slice(&req_buf[..n]);
            if expected_total.is_none() {
                if let Some(pos) = req_bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let hdr = String::from_utf8_lossy(&req_bytes[..pos]);
                    let content_len = hdr
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    expected_total = Some(pos + 4 + content_len);
                }
            }
        }
        let req_str = String::from_utf8_lossy(&req_bytes).into_owned();
        assert!(req_str.contains("\"stream\":true"), "request must enable stream: {req_str}");
        assert!(
            req_str.contains("\"include_usage\":true"),
            "request must ask for include_usage: {req_str}"
        );

        let chunks = [
            "data: {\"id\":\"chatcmpl-sse-1\",\"model\":\"deepseek-v4.1-flash-1214\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking...\"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"chatcmpl-sse-1\",\"model\":\"deepseek-v4.1-flash-1214\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"O\"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"chatcmpl-sse-1\",\"model\":\"deepseek-v4.1-flash-1214\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"K\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"id\":\"chatcmpl-sse-1\",\"model\":\"deepseek-v4.1-flash-1214\",\"choices\":[],\"usage\":{\"prompt_tokens\":50,\"completion_tokens\":15,\"total_tokens\":65,\"prompt_tokens_details\":{\"cached_tokens\":10}}}\n\n",
            "data: [DONE]\n\n",
        ];
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
            .unwrap();
        for c in chunks {
            let hdr = format!("{:x}\r\n", c.len());
            stream.write_all(hdr.as_bytes()).unwrap();
            stream.write_all(c.as_bytes()).unwrap();
            stream.write_all(b"\r\n").unwrap();
            stream.flush().unwrap();
        }
        let _ = stream.write_all(b"0\r\n\r\n");
        let _ = stream.flush();
    });

    let base_url = format!("http://{addr}/v1");
    let headers = BTreeMap::new();
    let cancel = AtomicBool::new(false);
    let messages = vec![ChatMessage {
        role: "user".to_string(),
        content: "ping".to_string(),
    }];
    let res = post_openai_chat_with_stream(
        &base_url,
        None,
        &headers,
        "deepseek-v4.1-flash-1214",
        &messages,
        Some(16),
        true,
        5000,
        &cancel,
    )
    .unwrap();
    assert_eq!(res.response_id, "chatcmpl-sse-1");
    assert_eq!(res.model, "deepseek-v4.1-flash-1214");
    assert_eq!(res.text, "OK");
    assert_eq!(res.finish_reason, "stop");
    assert!(res.usage.usage_known);
    assert_eq!(res.usage.prompt_tokens, Some(50));
    assert_eq!(res.usage.completion_tokens, Some(15));
    assert_eq!(res.usage.total_tokens, Some(65));
    assert_eq!(res.usage.cached_tokens, Some(10));

    server.join().unwrap();
}

#[test]
fn endpoint_config_stream_defaults_false_and_parses_true() {
    let base_toml = r#"
id = "ep-default"
family = "openai"
base_url = "https://api.example.com/v1"
model = "test-model"
"#;
    let ep_default: crate::config::EndpointConfig = toml::from_str(base_toml).unwrap();
    assert!(!ep_default.stream);

    let stream_toml = format!("{base_toml}stream = true\n");
    let ep_stream: crate::config::EndpointConfig = toml::from_str(&stream_toml).unwrap();
    assert!(ep_stream.stream);
}
