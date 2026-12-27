//! Offline integration tests for local GPU power-status aggregation and action proxying.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axon_pool::{
    CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, EndpointConfig, PoolConfig, PoolLedger,
    PoolScheduler, spawn_daemon,
};
use serde_json::{Value, json};
use tempfile::TempDir;

#[derive(Default)]
struct MockGatewayState {
    status_hits: AtomicUsize,
    last_action_path: Mutex<String>,
    last_action_body: Mutex<Value>,
    status_payload: Mutex<Value>,
    action_busy: AtomicBool,
}

fn read_http_req(stream: &mut std::net::TcpStream) -> (String, String, String) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    let header_end = loop {
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 {
            break buf.len();
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    let mut content_len = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            content_len = v.trim().parse().unwrap_or(0);
        }
    }
    let mut body = if header_end < buf.len() {
        buf[header_end..].to_vec()
    } else {
        Vec::new()
    };
    while body.len() < content_len {
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_len);
    (method, path, String::from_utf8_lossy(&body).into_owned())
}

fn spawn_mock_gateway(
    initial_status: Value,
) -> (
    u16,
    Arc<MockGatewayState>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    let state = Arc::new(MockGatewayState {
        status_payload: Mutex::new(initial_status),
        ..Default::default()
    });
    let stop = Arc::new(AtomicBool::new(false));
    let st_ref = Arc::clone(&state);
    let stop_ref = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        while !stop_ref.load(Ordering::Acquire) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(10));
                continue;
            };
            let _ = stream.set_nonblocking(false);
            let (method, path, raw_body) = read_http_req(&mut stream);
            let (code, reason, resp) = if method == "GET" && path == "/cluster/status" {
                st_ref.status_hits.fetch_add(1, Ordering::Relaxed);
                let payload = st_ref.status_payload.lock().unwrap().clone();
                (200, "OK", payload)
            } else if method == "POST"
                && matches!(
                    path.as_str(),
                    "/cluster/wake" | "/cluster/poweroff" | "/cluster/reboot"
                )
            {
                let parsed: Value = serde_json::from_str(&raw_body).unwrap_or_else(|_| json!({}));
                *st_ref.last_action_path.lock().unwrap() = path.clone();
                *st_ref.last_action_body.lock().unwrap() = parsed.clone();
                let force = parsed
                    .get("force")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if st_ref.action_busy.load(Ordering::Acquire) && path != "/cluster/wake" && !force {
                    (
                        409,
                        "Conflict",
                        json!({
                            "ok": false,
                            "error": {"type": "nodes_busy", "message": "nodes have in-flight requests"},
                            "busy_nodes": [{"node": "gpu-a", "in_flight": 2}],
                        }),
                    )
                } else {
                    let status_str = match path.as_str() {
                        "/cluster/wake" => "wake_started",
                        "/cluster/poweroff" => "poweroff_started",
                        _ => "reboot_started",
                    };
                    (
                        202,
                        "Accepted",
                        json!({"ok": true, "status": status_str, "nodes": ["gpu-a"]}),
                    )
                }
            } else {
                (404, "Not Found", json!({"error": {"message": "not found"}}))
            };
            let bytes = serde_json::to_vec(&resp).unwrap();
            let head = format!(
                "HTTP/1.1 {code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                bytes.len()
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&bytes);
            let _ = stream.flush();
        }
    });
    (port, state, stop, handle)
}

fn http_call(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let body_bytes = body.map(str::as_bytes).unwrap_or(&[]);
    let mut req =
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if body.is_some() {
        req.push_str(&format!("Content-Length: {}\r\n", body_bytes.len()));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).unwrap();
    if !body_bytes.is_empty() {
        stream.write_all(body_bytes).unwrap();
    }
    stream.flush().unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body_part) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (code, body_part.to_string())
}

fn extract_ui_token(html: &str) -> String {
    let marker = "token:\"";
    let start = html.find(marker).expect("dashboard embeds token") + marker.len();
    let end = html[start..].find('"').expect("closing quote") + start;
    html[start..end].to_string()
}

fn make_daemon_opts(dir: &Path) -> DaemonOptions {
    let state_dir = dir.join("state");
    DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        worktree_dir: state_dir.join("worktrees"),
        config_path: state_dir.join("pool.toml"),
        db_path: state_dir.join("pool.db"),
        state_dir,
        allow_writer: false,
        probe_on_start: false,
        inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: None,
    }
}

fn local_ep(id: &str, url: &str, model: &str, enabled: bool) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled,
        family: "qwen".into(),
        base_url: url.into(),
        model: model.into(),
        cost_tier: CostTier::FreePool,
        capabilities: vec!["text".into(), "local-gpu".into()],
        allow_private_network: true,
        supports_tools: false,
        ..EndpointConfig::default()
    }
}

#[test]
fn power_status_aggregates_states_and_actions_proxy_safely() {
    let tmp = TempDir::new().unwrap();
    let opts = make_daemon_opts(tmp.path());

    let initial_status = json!({
        "ok": true,
        "online_count": 2,
        "online_nodes": {
            "gpu-a": {"gpu": "Mock GPU A", "in_flight": 1},
            "gpu-b": {"gpu": "Mock GPU B", "in_flight": 0},
        },
        "pools": {
            "m-online": {"preferred": ["gpu-a"], "preferred_online": ["gpu-a"], "pending_ops": {}},
            "m-partial": {"preferred": ["gpu-b", "gpu-c"], "preferred_online": ["gpu-b"], "pending_ops": {}},
            "m-offline": {"preferred": ["gpu-d"], "preferred_online": [], "pending_ops": {}},
            "m-waking": {"preferred": ["gpu-e"], "preferred_online": [], "pending_ops": {"gpu-e": {"action": "wake", "phase": "waiting_online"}}},
            "m-reboot": {"preferred": ["gpu-f"], "preferred_online": [], "pending_ops": {"gpu-f": {"action": "reboot", "phase": "waiting_offline"}}},
            "m-offing": {"preferred": ["gpu-g"], "preferred_online": [], "pending_ops": {"gpu-g": {"action": "poweroff", "phase": "waiting_offline"}}},
        },
        "pending_ops": {
            "gpu-e": {"action": "wake"},
            "gpu-f": {"action": "reboot"},
            "gpu-g": {"action": "poweroff"},
        }
    });
    let (gw_port, gw_state, gw_stop, gw_handle) = spawn_mock_gateway(initial_status);
    let gw_url = format!("http://127.0.0.1:{gw_port}/v1");

    let mut cfg = PoolConfig::default();
    cfg.endpoints
        .push(local_ep("ep-online", &gw_url, "m-online", true));
    cfg.endpoints
        .push(local_ep("ep-partial", &gw_url, "m-partial", true));
    cfg.endpoints
        .push(local_ep("ep-offline", &gw_url, "m-offline", false));
    cfg.endpoints
        .push(local_ep("ep-waking", &gw_url, "m-waking", true));
    cfg.endpoints
        .push(local_ep("ep-reboot", &gw_url, "m-reboot", true));
    cfg.endpoints
        .push(local_ep("ep-offing", &gw_url, "m-offing", true));
    cfg.endpoints.push(EndpointConfig {
        id: "ep-remote".into(),
        display_name: "remote".into(),
        enabled: true,
        family: "openai".into(),
        base_url: "https://example.invalid/v1".into(),
        model: "gpt-test".into(),
        cost_tier: CostTier::FreePool,
        capabilities: vec!["text".into()],
        allow_private_network: false,
        ..EndpointConfig::default()
    });

    let ledger = PoolLedger::open(&opts.db_path).unwrap();
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    let daemon = spawn_daemon(opts, sched).unwrap();
    let port = daemon.port();

    let (_, html) = http_call(port, "GET", "/", &[], None);
    let ui_token = extract_ui_token(&html);

    // 1. /api/jobs marks only local-gpu + allow_private_network endpoints as powerControllable.
    let (code, jobs_raw) = http_call(port, "GET", "/api/jobs", &[], None);
    assert_eq!(code, 200);
    let jobs_json: Value = serde_json::from_str(&jobs_raw).unwrap();
    let eps = jobs_json["slots"]["endpoints"].as_array().unwrap();
    let find_ep = |id: &str| eps.iter().find(|e| e["id"] == id).unwrap();
    assert_eq!(find_ep("ep-online")["powerControllable"], json!(true));
    assert_eq!(find_ep("ep-remote")["powerControllable"], Value::Null);

    // 2. /api/endpoints/power-status deduplicates gateway calls and maps all states.
    let (code, ps_raw) = http_call(
        port,
        "GET",
        "/api/endpoints/power-status?fresh=1",
        &[],
        None,
    );
    assert_eq!(code, 200);
    let ps: Value = serde_json::from_str(&ps_raw).unwrap();
    assert_eq!(gw_state.status_hits.load(Ordering::Relaxed), 1);
    let map = ps["endpoints"].as_object().unwrap();
    assert_eq!(map["ep-online"]["state"], "online");
    assert_eq!(map["ep-online"]["inFlight"], 1);
    assert_eq!(map["ep-partial"]["state"], "partial");
    assert_eq!(map["ep-offline"]["state"], "offline");
    assert_eq!(map["ep-waking"]["state"], "waking");
    assert_eq!(map["ep-reboot"]["state"], "rebooting");
    assert_eq!(map["ep-offing"]["state"], "powering_off");
    assert!(!map.contains_key("ep-remote"));

    // 3. TTL cache deduplicates immediate repeated GET.
    let (code, _) = http_call(port, "GET", "/api/endpoints/power-status", &[], None);
    assert_eq!(code, 200);
    assert_eq!(gw_state.status_hits.load(Ordering::Relaxed), 1);

    // 4. Auth, validation, and non-local guard checks.
    let (code, _) = http_call(
        port,
        "POST",
        "/api/endpoints/ep-online/power",
        &[("Content-Type", "application/json")],
        Some(r#"{"action":"wake"}"#),
    );
    assert_eq!(code, 401);

    let auth_hdrs = [
        ("Content-Type", "application/json"),
        ("X-Axon-Ui-Token", ui_token.as_str()),
    ];
    let (code, _) = http_call(
        port,
        "POST",
        "/api/endpoints/ep-remote/power",
        &auth_hdrs,
        Some(r#"{"action":"wake"}"#),
    );
    assert_eq!(code, 400);

    let (code, _) = http_call(
        port,
        "POST",
        "/api/endpoints/ep-online/power",
        &auth_hdrs,
        Some(r#"{"action":"explode"}"#),
    );
    assert_eq!(code, 400);

    // 5. Valid wake / reboot / poweroff proxy payload and cache invalidation.
    for (action, expected_path) in [
        ("wake", "/cluster/wake"),
        ("reboot", "/cluster/reboot"),
        ("poweroff", "/cluster/poweroff"),
    ] {
        let body = format!(r#"{{"action":"{action}"}}"#);
        let (code, out_raw) = http_call(
            port,
            "POST",
            "/api/endpoints/ep-online/power",
            &auth_hdrs,
            Some(&body),
        );
        assert_eq!(code, 200, "action {action} body={out_raw}");
        assert_eq!(*gw_state.last_action_path.lock().unwrap(), expected_path);
        let sent = gw_state.last_action_body.lock().unwrap().clone();
        assert_eq!(sent["model"], "m-online");
        assert_eq!(sent["async"], json!(true));
        assert_eq!(sent["force"], json!(false));
    }

    // Cache was cleared by the action, so a non-fresh GET hits gateway again.
    let (code, _) = http_call(port, "GET", "/api/endpoints/power-status", &[], None);
    assert_eq!(code, 200);
    assert_eq!(gw_state.status_hits.load(Ordering::Relaxed), 2);

    // 6. 409 busy propagation and force=true override.
    gw_state.action_busy.store(true, Ordering::Release);
    let (code, busy_raw) = http_call(
        port,
        "POST",
        "/api/endpoints/ep-online/power",
        &auth_hdrs,
        Some(r#"{"action":"poweroff","force":false}"#),
    );
    assert_eq!(code, 409);
    let busy_json: Value = serde_json::from_str(&busy_raw).unwrap();
    assert_eq!(busy_json["code"], "nodes_busy");
    assert_eq!(busy_json["busyNodes"].as_array().unwrap().len(), 1);

    let (code, _) = http_call(
        port,
        "POST",
        "/api/endpoints/ep-online/power",
        &auth_hdrs,
        Some(r#"{"action":"poweroff","force":true}"#),
    );
    assert_eq!(code, 200);
    assert_eq!(
        gw_state.last_action_body.lock().unwrap()["force"],
        json!(true)
    );

    daemon.stop();
    gw_stop.store(true, Ordering::Release);
    let _ = gw_handle.join();
}

#[test]
fn unreachable_gateway_reports_unreachable_status() {
    let tmp = TempDir::new().unwrap();
    let opts = make_daemon_opts(tmp.path());

    let dead_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_port = dead_listener.local_addr().unwrap().port();
    drop(dead_listener);
    let dead_url = format!("http://127.0.0.1:{dead_port}/v1");

    let mut cfg = PoolConfig::default();
    cfg.endpoints
        .push(local_ep("ep-dead", &dead_url, "m-offline", true));

    let ledger = PoolLedger::open(&opts.db_path).unwrap();
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    let daemon = spawn_daemon(opts, sched).unwrap();
    let port = daemon.port();

    let (code, ps_raw) = http_call(
        port,
        "GET",
        "/api/endpoints/power-status?fresh=1",
        &[],
        None,
    );
    assert_eq!(code, 200);
    let ps: Value = serde_json::from_str(&ps_raw).unwrap();
    assert_eq!(ps["endpoints"]["ep-dead"]["state"], "unreachable");
    assert_eq!(ps["endpoints"]["ep-dead"]["reachable"], json!(false));

    daemon.stop();
}
