//! Offline integration tests for relay endpoint management, `/v1/models` discovery,
//! local secret vault isolation, and zero-restart daemon hot-reload.

use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use axon_pool::{
    DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, PoolConfig, PoolLedger, PoolScheduler, spawn_daemon,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn synthetic_key() -> String {
    format!("{}-{}-{}", "unit", "relay", "alpha987654")
}

fn read_http_req(stream: &mut std::net::TcpStream) -> (String, String, String, String) {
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
    let mut auth = String::new();
    let mut content_len = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let lk = k.trim().to_ascii_lowercase();
            if lk == "authorization" {
                auth = v.trim().to_string();
            } else if lk == "content-length" {
                content_len = v.trim().parse().unwrap_or(0);
            }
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
    (
        method,
        path,
        auth,
        String::from_utf8_lossy(&body).into_owned(),
    )
}

fn spawn_mock_relay(
    expected_key: String,
) -> (
    u16,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let models_hits = Arc::new(AtomicUsize::new(0));
    let chat_hits = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let mh = Arc::clone(&models_hits);
    let ch = Arc::clone(&chat_hits);
    let st = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        let expected_hdr = format!("Bearer {expected_key}");
        while !st.load(Ordering::Acquire) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(10));
                continue;
            };
            let _ = stream.set_nonblocking(false);
            let (method, path, auth, body) = read_http_req(&mut stream);
            let (status, resp_body) = if auth != expected_hdr {
                (
                    "401 Unauthorized",
                    json!({"error": {"message": "bad credentials"}}),
                )
            } else if method == "GET" && path == "/v1/models" {
                mh.fetch_add(1, Ordering::Relaxed);
                (
                    "200 OK",
                    json!({
                        "object": "list",
                        "data": [
                            {"id": "relay-beta"},
                            {"id": "relay-alpha"},
                            {"id": "relay-gamma"}
                        ]
                    }),
                )
            } else if method == "POST" && path == "/v1/chat/completions" {
                ch.fetch_add(1, Ordering::Relaxed);
                let req_json: Value = serde_json::from_str(&body).unwrap_or_default();
                let model = req_json["model"].as_str().unwrap_or("unknown");
                (
                    "200 OK",
                    json!({
                        "id": "chatcmpl_mock_1",
                        "model": model,
                        "choices": [{
                            "index": 0,
                            "finish_reason": "stop",
                            "message": {
                                "role": "assistant",
                                "content": format!("RELAY_OK:{model}")
                            }
                        }],
                        "usage": {
                            "prompt_tokens": 12,
                            "completion_tokens": 5,
                            "total_tokens": 17
                        }
                    }),
                )
            } else {
                ("404 Not Found", json!({"error": {"message": "not found"}}))
            };
            let payload = serde_json::to_vec(&resp_body).unwrap();
            let raw = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            );
            let _ = stream.write_all(raw.as_bytes());
            let _ = stream.write_all(&payload);
            let _ = stream.flush();
        }
    });
    (port, models_hits, chat_hits, stop, handle)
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
    let start = html
        .find(marker)
        .expect("dashboard HTML must embed CFG.token")
        + marker.len();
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

#[test]
fn dashboard_relay_management_models_fetch_and_hot_reload_end_to_end() {
    let tmp = TempDir::new().unwrap();
    let opts = make_daemon_opts(tmp.path());
    let config_path = opts.config_path.clone();
    let secrets_path = opts.state_dir.join("secrets.toml");

    let key = synthetic_key();
    let (mock_port, models_hits, chat_hits, mock_stop, mock_handle) = spawn_mock_relay(key.clone());

    let ledger = PoolLedger::open(&opts.db_path).unwrap();
    let scheduler = Arc::new(PoolScheduler::new(PoolConfig::default(), ledger).unwrap());
    let daemon = spawn_daemon(opts, scheduler).unwrap();
    let port = daemon.port();

    // 1. Dashboard embeds UI token and relay management UI markers.
    let (code, html) = http_call(port, "GET", "/", &[], None);
    assert_eq!(code, 200);
    assert!(html.contains("+ 添加中转站 API"));
    assert!(html.contains("手动获取模型"));
    let ui_token = extract_ui_token(&html);

    // 2. Auth & CSRF origin enforcement.
    let (unauth_code, _) = http_call(port, "GET", "/api/endpoints", &[], None);
    assert_eq!(unauth_code, 401);

    let (csrf_code, _) = http_call(
        port,
        "GET",
        "/api/endpoints",
        &[
            ("X-Axon-Ui-Token", &ui_token),
            ("Sec-Fetch-Site", "cross-site"),
        ],
        None,
    );
    assert_eq!(csrf_code, 403);

    let (list_code, list_body) = http_call(
        port,
        "GET",
        "/api/endpoints",
        &[("X-Axon-Ui-Token", &ui_token)],
        None,
    );
    assert_eq!(list_code, 200);
    let list_json: Value = serde_json::from_str(&list_body).unwrap();
    assert_eq!(list_json["endpoints"].as_array().unwrap().len(), 0);

    // 3. Manual /v1/models fetch with inline key.
    let fetch_req = serde_json::to_string(&json!({
        "baseUrl": format!("127.0.0.1:{mock_port}/v1"),
        "apiKey": key,
        "allowPrivateNetwork": false
    }))
    .unwrap();
    let (fetch_code, fetch_body) = http_call(
        port,
        "POST",
        "/api/endpoints/models",
        &[
            ("X-Axon-Ui-Token", &ui_token),
            ("Content-Type", "application/json"),
        ],
        Some(&fetch_req),
    );
    assert_eq!(fetch_code, 200, "fetch failed: {fetch_body}");
    let fetch_json: Value = serde_json::from_str(&fetch_body).unwrap();
    assert_eq!(fetch_json["count"], 3);
    assert_eq!(
        fetch_json["models"],
        json!(["relay-alpha", "relay-beta", "relay-gamma"])
    );
    assert_eq!(models_hits.load(Ordering::Relaxed), 1);

    // 4. Create endpoint; verify pool.toml is secret-free while secrets.toml stores the key.
    let create_req = serde_json::to_string(&json!({
        "mode": "create",
        "displayName": "Test Relay",
        "baseUrl": format!("127.0.0.1:{mock_port}/v1/chat/completions"),
        "apiKey": key,
        "model": "relay-alpha",
        "allowedModels": ["relay-alpha", "relay-beta"],
        "costTier": "free_pool",
        "maxConcurrency": 2,
        "supportsTools": true
    }))
    .unwrap();
    let (create_code, create_body) = http_call(
        port,
        "POST",
        "/api/endpoints",
        &[
            ("X-Axon-Ui-Token", &ui_token),
            ("Content-Type", "application/json"),
        ],
        Some(&create_req),
    );
    assert_eq!(create_code, 200, "create failed: {create_body}");
    let create_json: Value = serde_json::from_str(&create_body).unwrap();
    assert_eq!(create_json["created"], true);
    let ep_id = create_json["id"].as_str().unwrap().to_string();
    assert_eq!(ep_id, "relay-test-relay");

    let pool_toml_raw = fs::read_to_string(&config_path).unwrap();
    assert!(!pool_toml_raw.contains(&key), "pool.toml leaked secret!");
    assert!(pool_toml_raw.contains("relay-alpha"));
    let secrets_toml_raw = fs::read_to_string(&secrets_path).unwrap();
    assert!(secrets_toml_raw.contains(&key));

    let (list2_code, list2_body) = http_call(
        port,
        "GET",
        "/api/endpoints",
        &[("X-Axon-Ui-Token", &ui_token)],
        None,
    );
    assert_eq!(list2_code, 200);
    assert!(!list2_body.contains(&key));
    let list2_json: Value = serde_json::from_str(&list2_body).unwrap();
    assert_eq!(list2_json["endpoints"][0]["keyPresent"], true);
    assert_eq!(list2_json["endpoints"][0]["keyStoredInVault"], true);

    // 5. Same-origin edit-mode model fetch reuses stored key; changed port is rejected (400).
    let reuse_req = serde_json::to_string(&json!({
        "baseUrl": format!("http://127.0.0.1:{mock_port}/v1"),
        "apiKey": "",
        "endpointId": ep_id,
        "allowPrivateNetwork": false
    }))
    .unwrap();
    let (reuse_code, reuse_body) = http_call(
        port,
        "POST",
        "/api/endpoints/models",
        &[
            ("X-Axon-Ui-Token", &ui_token),
            ("Content-Type", "application/json"),
        ],
        Some(&reuse_req),
    );
    assert_eq!(reuse_code, 200, "reuse fetch failed: {reuse_body}");
    assert_eq!(models_hits.load(Ordering::Relaxed), 2);

    let exfil_req = serde_json::to_string(&json!({
        "baseUrl": format!("http://127.0.0.1:{}/v1", mock_port.saturating_add(1)),
        "apiKey": "",
        "endpointId": ep_id,
        "allowPrivateNetwork": false
    }))
    .unwrap();
    let (exfil_code, _) = http_call(
        port,
        "POST",
        "/api/endpoints/models",
        &[
            ("X-Axon-Ui-Token", &ui_token),
            ("Content-Type", "application/json"),
        ],
        Some(&exfil_req),
    );
    assert_eq!(exfil_code, 400);

    // 6. Hot-reloaded endpoint serves MCP axon_dispatch immediately without daemon restart.
    let mcp_req = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "axon_dispatch",
            "arguments": {
                "prompt": "ping relay",
                "role": "readonly",
                "async": false,
                "maxCostTier": "free_pool"
            }
        }
    }))
    .unwrap();
    let (mcp_code, mcp_body) = http_call(
        port,
        "POST",
        "/mcp",
        &[("Content-Type", "application/json")],
        Some(&mcp_req),
    );
    assert_eq!(mcp_code, 200, "mcp dispatch failed: {mcp_body}");
    let mcp_json: Value = serde_json::from_str(&mcp_body).unwrap();
    assert_eq!(mcp_json["result"]["isError"], false, "mcp err: {mcp_body}");
    let inner_text = mcp_json["result"]["content"][0]["text"].as_str().unwrap();
    assert!(inner_text.contains("RELAY_OK:relay-alpha"), "{inner_text}");
    assert_eq!(chat_hits.load(Ordering::Relaxed), 1);

    // 7. Delete removes endpoint from pool.toml and cleans up exclusive secret from secrets.toml.
    let (del_code, del_body) = http_call(
        port,
        "DELETE",
        &format!("/api/endpoints/{ep_id}"),
        &[("X-Axon-Ui-Token", &ui_token)],
        None,
    );
    assert_eq!(del_code, 200, "delete failed: {del_body}");
    let pool_toml_after = fs::read_to_string(&config_path).unwrap();
    assert!(!pool_toml_after.contains(&ep_id));
    let secrets_toml_after = fs::read_to_string(&secrets_path).unwrap();
    assert!(!secrets_toml_after.contains(&key));

    let (list3_code, list3_body) = http_call(
        port,
        "GET",
        "/api/endpoints",
        &[("X-Axon-Ui-Token", &ui_token)],
        None,
    );
    assert_eq!(list3_code, 200);
    let list3_json: Value = serde_json::from_str(&list3_body).unwrap();
    assert_eq!(list3_json["endpoints"].as_array().unwrap().len(), 0);

    daemon.stop();
    mock_stop.store(true, Ordering::Release);
    let _ = mock_handle.join();
}
