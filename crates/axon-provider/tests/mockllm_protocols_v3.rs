use axon_provider::mockllm::{MockLlmServer, MockProtocol, MockStep, MockToolCall, MockUsage};
use axon_provider::{LegacyAdapterConfig, LegacyAxonAdapter, Provider};
use axon_provider::{ProviderError, ProviderRequest};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

fn step(protocol: MockProtocol, limit: Option<usize>, delay: u64) -> MockStep {
    let model = "demo".into();
    let chunks = vec!["hello".into(), " world".into()];
    let tool_calls = vec![MockToolCall {
        id: "call1".into(),
        name: "lookup".into(),
        arguments_json: r#"{"x":2}"#.into(),
    }];
    let usage = Some(MockUsage {
        prompt_tokens: 10,
        completion_tokens: 5,
        cached_tokens: 2,
    });
    match protocol {
        MockProtocol::OpenAi => MockStep::OpenAiChat {
            model,
            stream: true,
            chunks,
            reasoning: Some("plan".into()),
            tool_calls,
            usage,
            truncate_after_chunks: limit,
            delay_before_first_byte_ms: delay,
        },
        MockProtocol::Anthropic => MockStep::AnthropicMessage {
            model,
            stream: true,
            chunks,
            thinking: Some("plan".into()),
            tool_calls,
            usage,
            truncate_after_chunks: limit,
            delay_before_first_byte_ms: delay,
        },
        MockProtocol::Gemini => MockStep::GeminiGenerate {
            model,
            stream: true,
            chunks,
            thought: Some("plan".into()),
            tool_calls,
            usage,
            truncate_after_chunks: limit,
            delay_before_first_byte_ms: delay,
        },
    }
}

fn request(server: &MockLlmServer, request: &str) -> std::io::Result<String> {
    let mut socket = TcpStream::connect(("127.0.0.1", server.port()))?;
    socket.set_read_timeout(Some(Duration::from_secs(3)))?;
    socket.write_all(request.as_bytes())?;
    let mut response = String::new();
    socket.read_to_string(&mut response)?;
    Ok(response)
}

fn post(server: &MockLlmServer, path: &str) -> std::io::Result<String> {
    request(
        server,
        &format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{{}}"),
    )
}

#[test]
fn protocol_streams_and_truncation() -> std::io::Result<()> {
    for (protocol, path, markers, end) in [
        (
            MockProtocol::OpenAi,
            "/v1/chat/completions",
            vec!["reasoning_content", "tool_calls", "cached_tokens"],
            "data: [DONE]",
        ),
        (
            MockProtocol::Anthropic,
            "/v1/messages",
            vec![
                "message_start",
                "thinking_delta",
                "text_delta",
                "tool_use",
                "input_json_delta",
                "content_block_stop",
                "message_delta",
            ],
            "event: message_stop",
        ),
        (
            MockProtocol::Gemini,
            "/v1beta/models/demo:streamGenerateContent?alt=sse",
            vec!["\"thought\":true", "functionCall", "usageMetadata"],
            "finishReason",
        ),
    ] {
        let server =
            MockLlmServer::start(vec![step(protocol, None, 0), step(protocol, Some(2), 0)])?;
        let response = post(&server, path)?;
        for marker in markers
            .iter()
            .chain([&end, &"hello", &" world", &"plan", &"lookup"])
        {
            assert!(response.contains(marker), "missing {marker} in {response}");
        }
        let partial = post(&server, path)?;
        assert_eq!(partial.matches("data: ").count(), 2);
        assert!(!partial.contains(end));
        assert_eq!(server.remaining_steps(), 0);
        let requests = server.recorded_requests();
        assert_eq!(requests[0].path, path);
        assert_eq!(requests[0].body, "{}");
    }
    Ok(())
}

#[test]
fn openai_truncation() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockLlmServer::start(vec![step(MockProtocol::OpenAi, Some(2), 0)])?;
    let client = LegacyAxonAdapter::new(LegacyAdapterConfig {
        enabled: true,
        base_url: server.base_url(),
        ..LegacyAdapterConfig::default()
    });
    let mut req = ProviderRequest::simple("id", "demo", "hi");
    req.stream = true;
    let result = client.invoke(&req, &AtomicBool::new(false), &mut |_| {});
    assert!(
        matches!(result, Err(ProviderError::StreamTruncated { .. })),
        "{result:?}"
    );
    Ok(())
}

#[test]
fn error_statuses_and_retry_after() -> std::io::Result<()> {
    let server = MockLlmServer::start_dynamic()?;
    for (path, status) in [
        ("/v1/chat/completions", 429),
        ("/v1/chat/completions", 500),
        ("/v1/messages", 529),
        ("/v1beta/models/demo:generateContent", 429),
    ] {
        server.push_step(MockStep::HttpError {
            status,
            body: "busy".into(),
            retry_after_secs: (status == 429).then_some(3),
        });
        let response = post(&server, path)?;
        assert!(response.starts_with(&format!("HTTP/1.1 {status} ")));
        assert_eq!(response.contains("Retry-After: 3\r\n"), status == 429);
        assert!(response.ends_with("\r\n\r\nbusy"));
    }
    Ok(())
}

#[test]
fn models_chunked_body_and_delay() -> std::io::Result<()> {
    let server = MockLlmServer::start(vec![
        MockStep::ModelsList {
            models: vec!["demo".into()],
        },
        step(MockProtocol::OpenAi, None, 70),
    ])?;
    let models = request(
        &server,
        "GET /v1/models HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )?;
    assert!(models.contains("\"id\":\"demo\""));
    let start = Instant::now();
    request(
        &server,
        "POST /v1/chat/completions HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n1\r\n}\r\n0\r\n\r\n",
    )?;
    assert!(start.elapsed() >= Duration::from_millis(65));
    let recorded = server.recorded_requests();
    assert_eq!(recorded[0].method, "GET");
    assert_eq!(recorded[1].headers["transfer-encoding"], "chunked");
    assert_eq!(recorded[1].body, "{}");
    Ok(())
}
