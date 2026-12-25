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
