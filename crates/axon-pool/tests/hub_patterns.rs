use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::daemon::request_daemon_shutdown_with_drain;
use axon_pool::scheduler_writer_policy::compute_error_cooldown_ms;
use axon_pool::{
    BurstRotationTracker, CostTier, DEAD_MODEL_COOLDOWN_MS, DEFAULT_INLINE_UTF16_LIMIT,
    DaemonHandle, DaemonOptions, EndpointConfig, LoopGuardAction, PoolConfig, PoolError,
    PoolLedger, PoolScheduler, ToolCall, ToolFunctionCall, WriterLoopGuard,
    is_dead_model_http_error, parse_retry_after_ms, rotate_equivalent_prefix, spawn_daemon,
};
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(5);

fn mock_openai(
    content: &'static str,
    delay: Duration,
    requests: usize,
) -> (SocketAddr, mpsc::Receiver<()>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (started, received) = mpsc::channel();
    let server = thread::spawn(move || {
        let body = json!({
            "id": "chatcmpl-mock",
            "object": "chat.completion",
            "model": "mock-model",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        })
        .to_string();
        for _ in 0..requests {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(TIMEOUT)).unwrap();
            let mut reader = BufReader::new(&socket);
            let mut length = None;
            for line in reader.by_ref().lines() {
                let line = line.unwrap();
                if line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = Some(value.trim().parse::<usize>().unwrap());
                }
            }
            let mut payload = vec![0; length.expect("missing content-length")];
            reader.read_exact(&mut payload).unwrap();
            started.send(()).unwrap();
            thread::sleep(delay);
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    (addr, received, server)
}

fn start_daemon(state_dir: &Path, upstream: SocketAddr) -> DaemonHandle {
    let mut config = PoolConfig::default();
    config.policy.host_guard_enabled = false;
    config.policy.max_cost_tier = CostTier::FreePool;
    config.endpoints.push(EndpointConfig {
        id: "mock-free".into(),
        family: "openai".into(),
        model: "mock-model".into(),
        base_url: format!("http://{upstream}/v1"),
        allow_private_network: true,
        cost_tier: CostTier::FreePool,
        timeout_ms: 5_000,
        ..EndpointConfig::default()
    });
    let opts = DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: state_dir.to_owned(),
        worktree_dir: state_dir.join("worktrees"),
        config_path: state_dir.join("pool.toml"),
        db_path: state_dir.join("pool.sqlite"),
        allow_writer: false,
        probe_on_start: false,
        inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: None,
    };
    let ledger = PoolLedger::open(&opts.db_path).unwrap();
    let scheduler = PoolScheduler::new(config, ledger).unwrap();
    spawn_daemon(opts, Arc::new(scheduler)).unwrap()
}

struct Response {
    headers: String,
    body: String,
}

impl Response {
    fn assert_ok(&self) {
        assert!(
            self.headers.starts_with("HTTP/1.1 200 OK\r\n"),
            "{}",
            self.body
        );
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }
}

fn request(addr: SocketAddr, route: &str, extra_headers: &str, body: &str) -> Response {
    let mut socket = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    write!(
        socket,
        "{route} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\
         Content-Type: application/json\r\n{extra_headers}Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut raw = String::new();
    socket.read_to_string(&mut raw).unwrap();
    let (headers, body) = raw.split_once("\r\n\r\n").expect("missing HTTP headers");
    Response {
        headers: headers.into(),
        body: body.into(),
    }
}

fn chat(addr: SocketAddr, model: &str, stream: bool, headers: &str) -> Response {
    let body = json!({
        "model": model,
        "stream": stream,
        "messages": [{"role": "user", "content": "hi"}]
    });
    request(
        addr,
        "POST /v1/chat/completions",
        headers,
        &body.to_string(),
    )
}

#[test]
fn openai_gateway_models_chat_sse_and_cost_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let (upstream, _received, server) = mock_openai("GW_OK", Duration::ZERO, 2);
    let daemon = start_daemon(dir.path(), upstream);
    let addr = daemon.addr();

    let models = request(addr, "GET /v1/models", "", "");
    models.assert_ok();
    let list = models.json();
    assert_eq!(list["object"], "list");
    let data = list["data"].as_array().unwrap();
    for id in ["auto", "mock-free"] {
        assert!(data.iter().any(|model| model["id"] == id));
    }

    let completion = chat(addr, "auto", false, "");
    completion.assert_ok();
    assert!(
        completion
            .headers
            .lines()
            .any(|line| line.eq_ignore_ascii_case("X-Axon-Slot-Id: mock-free"))
    );
    assert_eq!(
        completion.json()["choices"][0]["message"]["content"],
        "GW_OK"
    );

    let sse = chat(addr, "mock-free", true, "");
    sse.assert_ok();
    assert!(
        sse.headers
            .to_ascii_lowercase()
            .contains("content-type: text/event-stream")
    );
    let mut events = sse.body.lines().filter(|line| !line.is_empty());
    let first = events.next().unwrap().strip_prefix("data: ").unwrap();
    let chunk: Value = serde_json::from_str(first).unwrap();
    assert_eq!(chunk["choices"][0]["delta"]["content"], "GW_OK");
    assert_eq!(events.next_back(), Some("data: [DONE]"));

    let denied = chat(addr, "auto", false, "x-axon-cost-tier: paid_high\r\n");
    assert!(denied.headers.starts_with("HTTP/1.1 403 "));
    assert_eq!(denied.json()["error"]["code"], "cost_tier_exceeded");
    daemon.stop();
    server.join().unwrap();
}

#[test]
fn retry_after_seconds_zero_negative_http_date_and_dead_model() {
    let now = 45_000;
    assert_eq!(parse_retry_after_ms("0", now), Some(0));
    assert_eq!(parse_retry_after_ms("1.2", now), Some(1_200));
    assert_eq!(parse_retry_after_ms("-5", now), None);
    assert_eq!(
        parse_retry_after_ms("Thu, 01 Jan 1970 00:01:00 GMT", now),
        Some(15_000)
    );
    assert!(is_dead_model_http_error(Some(404), "not found"));
    assert!(is_dead_model_http_error(Some(400), "model_not_found"));
    assert!(!is_dead_model_http_error(Some(429), "rate limit"));

    for ms in [0, 12_000] {
        let err = PoolError::Http {
            status: Some(429),
            message: format!("[retry_after_ms={ms}] rate limit"),
        };
        assert_eq!(
            compute_error_cooldown_ms(&err, false, "rate_limited_429", 0, false),
            ms
        );
    }
    let dead = PoolError::Http {
        status: Some(404),
        message: "model_not_found".into(),
    };
    assert_eq!(
        compute_error_cooldown_ms(&dead, false, "http_404", 0, false),
        DEAD_MODEL_COOLDOWN_MS
    );
}

#[test]
fn burst_rotation_spreads_distinct_tasks_and_keeps_sticky_logical_task() {
    let tracker = BurstRotationTracker::new();
    let seeds = ["task-a", "task-b", "task-c"].map(|task| tracker.resolve_seed(Some(task)));
    assert_eq!(seeds.map(|seed| seed % 3), [0, 1, 2]);
    let first_slots = seeds.map(|seed| {
        let mut slots = ["s0", "s1", "s2"];
        rotate_equivalent_prefix(&mut slots, seed, |_| ());
        slots[0]
    });
    assert_eq!(first_slots, ["s0", "s1", "s2"]);
    assert_eq!(tracker.resolve_seed(Some("task-a")), seeds[0]);

    for seed in 0..6 {
        let mut mixed = [("best", "a"), ("best", "b"), ("worse", "c")];
        rotate_equivalent_prefix(&mut mixed, seed, |slot| slot.0);
        let expected = if seed % 2 == 0 {
            ["a", "b"]
        } else {
            ["b", "a"]
        };
        assert_eq!([mixed[0].1, mixed[1].1], expected);
        assert_eq!(mixed[2], ("worse", "c"));
    }
}

#[test]
fn http_writer_loop_guard_recovers_on_nudge_and_aborts_stuck_loop() {
    use LoopGuardAction::{Abort, Continue, Nudge};

    let mut guard = WriterLoopGuard::new();
    let calls = [ToolCall {
        id: "read-1".into(),
        kind: "function".into(),
        function: ToolFunctionCall {
            name: "read_file".into(),
            arguments: json!({"path": "src/lib.rs"}).to_string(),
        },
    }];
    assert_eq!(guard.observe_turn(&calls, 0), Continue);
    assert!(matches!(guard.observe_turn(&calls, 0), Nudge(_)));
    assert_eq!(guard.observe_turn(&calls, 1), Continue);
    assert_eq!(guard.observe_turn(&calls, 1), Continue);
    assert!(matches!(guard.observe_turn(&calls, 1), Nudge(_)));
    assert_eq!(guard.observe_turn(&calls, 1), Continue);
    assert!(matches!(guard.observe_turn(&calls, 1), Abort(_)));
}

#[test]
fn graceful_shutdown_drain_releases_port_and_finishes_inflight_request() {
    let dir = tempfile::tempdir().unwrap();
    let (upstream, received, server) = mock_openai("DRAIN_OK", Duration::from_millis(450), 1);
    let daemon = start_daemon(dir.path(), upstream);
    let addr = daemon.addr();
    let client = thread::spawn(move || chat(addr, "auto", false, ""));

    // Start the delay only once the mock has read the entire upstream request.
    received.recv_timeout(TIMEOUT).unwrap();
    thread::sleep(Duration::from_millis(100));
    assert!(!client.is_finished());
    request_daemon_shutdown_with_drain(daemon.port(), dir.path(), 3_000).unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if std::net::TcpListener::bind(addr).is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "daemon still listening on {addr}"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let reply = client.join().unwrap();
    reply.assert_ok();
    assert_eq!(reply.json()["choices"][0]["message"]["content"], "DRAIN_OK");
    daemon.stop();
    server.join().unwrap();
}
