//! Dual-process integration tests for credential-free Axon (`axon-pool-daemon`) delegating to an
//! external Miton HTTP server (zero compile-time dependency on the standalone `Miton` repository).
//!
//! Verifies:
//! 1. Credential-free Axon (zero API keys in Axon state_dir/secrets.toml) delegates `/v1/models`
//!    and `/v1/chat/completions` to Miton using `--miton-url` + `--miton-token-file`.
//! 2. Read-only transition proxies (`GET /v1/compute/overview`, `GET /api/endpoints`) return
//!    `X-Axon-Deprecated-Proxy: use-miton`.
//! 3. Independent Axon restart preserves Miton's state cleanly.
//! 4. Stopping Miton yields explicit `503 miton_unreachable` without crashing Axon or corrupting `axon.db`.
//! 5. Restarting Miton on the same port auto-recovers Axon proxy calls without restarting Axon.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use axon_pool_daemon::{DaemonOptions, spawn_daemon_with_miton};
use axon_pool_scheduler::scheduler::PoolScheduler;
use axon_pool_transport::config::PoolConfig;
use axon_pool_transport::ledger::PoolLedger;
use axon_pool_transport::secrets::SecretStore;
use serde_json::{Value, json};
use tempfile::tempdir;

struct MockMiton {
    port: u16,
    chat_hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockMiton {
    fn start(bind_port: u16, required_token: &'static str, shared_hits: Arc<AtomicUsize>) -> Self {
        let listener = TcpListener::bind(format!("127.0.0.1:{bind_port}")).expect("bind mock miton");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().expect("addr").port();
        let stop = Arc::new(AtomicBool::new(false));
        let hits_bg = Arc::clone(&shared_hits);
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = [0u8; 8192];
                        let n = stream.read(&mut buf).unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req.lines().next().unwrap_or("");
                        let mut parts = first_line.split_whitespace();
                        let method = parts.next().unwrap_or("");
                        let path = parts.next().unwrap_or("");

                        let expected_hdr = format!("authorization: bearer {required_token}");
                        if method == "POST" && !req.to_ascii_lowercase().contains(&expected_hdr) {
                            let body = br#"{"error":{"code":"unauthorized","message":"missing bearer token"}}"#;
                            let resp = format!(
                                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes());
                            let _ = stream.write_all(body);
                            continue;
                        }

                        let (status, body) = match (method, path) {
                            ("GET", "/v1/models") => (
                                "200 OK",
                                json!({
                                    "object": "list",
                                    "data": [{
                                        "id": "miton-slot-1",
                                        "object": "model",
                                        "owned_by": "miton"
                                    }]
                                })
                                .to_string(),
                            ),
                            ("POST", "/v1/chat/completions") => {
                                hits_bg.fetch_add(1, Ordering::AcqRel);
                                (
                                    "200 OK",
                                    json!({
                                        "id": "cmpl-dual",
                                        "object": "chat.completion",
                                        "model": "mock-dual-model",
                                        "x_miton_slot_id": "miton-slot-1",
                                        "choices": [{
                                            "index": 0,
                                            "message": {"role": "assistant", "content": "dual process ok"},
                                            "finish_reason": "stop"
                                        }],
                                        "usage": {
                                            "prompt_tokens": 9,
                                            "completion_tokens": 4,
                                            "total_tokens": 13
                                        }
                                    })
                                    .to_string(),
                                )
                            }
                            ("GET", "/api/endpoints") => (
                                "200 OK",
                                json!({"ok": true, "endpoints": [{"id": "miton-slot-1"}]}).to_string(),
                            ),
                            ("GET", "/v1/compute/overview") => (
                                "200 OK",
                                json!({"ok": true, "service": "miton", "nodeCount": 0}).to_string(),
                            ),
                            ("GET", "/api/usage") => (
                                "200 OK",
                                json!({"ok": true, "summary": {"totalDispatches": hits_bg.load(Ordering::Acquire)}}).to_string(),
                            ),
                            _ => ("404 Not Found", json!({"error": "not_found"}).to_string()),
                        };

                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes());
                        let _ = stream.write_all(body.as_bytes());
                    }
                    Err(_) => thread::sleep(Duration::from_millis(10)),
                }
            }
        });

        Self {
            port,
            chat_hits: shared_hits,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        let scheme = "http";
        format!("{scheme}://127.0.0.1:{}", self.port)
    }

    fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for MockMiton {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn raw_http_call(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, String, Vec<u8>) {
    let mut stream =
        TcpStream::connect_timeout(&format!("127.0.0.1:{port}").parse().unwrap(), Duration::from_secs(3))
            .expect("connect");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(k);
        req.push_str(": ");
        req.push_str(v);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).expect("write hdrs");
    if !body.is_empty() {
        stream.write_all(body).expect("write body");
    }
    let _ = stream.flush();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read resp");
    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n").expect("http sep");
    let head = String::from_utf8_lossy(&raw[..sep]).to_string();
    let status: u16 = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status");
    (status, head, raw[sep + 4..].to_vec())
}

#[test]
fn credential_free_axon_delegates_to_miton_and_survives_miton_restart() {
    let root = tempdir().expect("tempdir");
    let axon_dir = root.path().join("axon_state");
    fs::create_dir_all(&axon_dir).unwrap();

    let token_file = axon_dir.join("miton.token");
    fs::write(&token_file, "shared-miton-bearer-token\n").expect("write token file");

    let shared_hits = Arc::new(AtomicUsize::new(0));
    let miton = MockMiton::start(0, "shared-miton-bearer-token", Arc::clone(&shared_hits));
    let miton_port = miton.port;
    let miton_url = miton.base_url();

    let boot_axon = || {
        let axon_db = axon_dir.join("axon.db");
        let ledger = PoolLedger::open(&axon_db).expect("axon ledger");
        let empty_secrets = Arc::new(SecretStore::empty());
        let sched = Arc::new(
            PoolScheduler::new(PoolConfig::default(), ledger)
                .expect("sched")
                .with_secret_store(empty_secrets),
        );
        let opts = DaemonOptions {
            host: "127.0.0.1".to_string(),
            port: 0,
            state_dir: axon_dir.clone(),
            worktree_dir: axon_dir.join("worktrees"),
            config_path: axon_dir.join("pool.toml"),
            db_path: axon_db,
            allow_writer: false,
            probe_on_start: false,
            inline_utf16_limit: 16_000,
            mcp_token: None,
        };
        spawn_daemon_with_miton(opts, sched, miton_url.clone(), Some(token_file.clone()))
            .expect("spawn axon with miton")
    };

    let axon = boot_axon();

    // 1. Credential-free Axon delegates GET /v1/models and POST /v1/chat/completions to Miton.
    let (st_m, _hdrs_m, body_m) = raw_http_call(axon.port(), "GET", "/v1/models", &[], &[]);
    assert_eq!(st_m, 200);
    let models_json: Value = serde_json::from_slice(&body_m).unwrap();
    assert!(
        models_json["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "miton-slot-1")
    );

    let chat_req = serde_json::to_vec(&json!({
        "model": "miton-slot-1",
        "messages": [{"role": "user", "content": "hello via axon"}]
    }))
    .unwrap();
    let (st_c, _hdrs_c, body_c) = raw_http_call(
        axon.port(),
        "POST",
        "/v1/chat/completions",
        &[("Content-Type", "application/json")],
        &chat_req,
    );
    assert_eq!(st_c, 200);
    let chat_json: Value = serde_json::from_slice(&body_c).unwrap();
    assert_eq!(chat_json["x_miton_slot_id"], "miton-slot-1");
    assert_eq!(chat_json["choices"][0]["message"]["content"], "dual process ok");
    assert_eq!(miton.chat_hits.load(Ordering::Acquire), 1);

    // 2. Deprecated read-only transition proxies include X-Axon-Deprecated-Proxy: use-miton.
    let (st_ep, hdrs_ep, _) = raw_http_call(axon.port(), "GET", "/api/endpoints", &[], &[]);
    assert_eq!(st_ep, 200);
    assert!(
        hdrs_ep
            .to_ascii_lowercase()
            .contains("x-axon-deprecated-proxy: use-miton")
    );
    let (st_cmp, hdrs_cmp, _) = raw_http_call(axon.port(), "GET", "/v1/compute/overview", &[], &[]);
    assert_eq!(st_cmp, 200);
    assert!(
        hdrs_cmp
            .to_ascii_lowercase()
            .contains("x-axon-deprecated-proxy: use-miton")
    );

    // 3. Restart Axon independently -> Miton keeps dispatch count intact.
    drop(axon);
    let axon2 = boot_axon();
    let (st_u, _hdrs_u, body_u) = raw_http_call(miton_port, "GET", "/api/usage", &[], &[]);
    assert_eq!(st_u, 200);
    let usage_json: Value = serde_json::from_slice(&body_u).unwrap();
    assert_eq!(usage_json["summary"]["totalDispatches"], 1);

    // 4. Stop Miton -> Axon returns 503 miton_unreachable cleanly and stays healthy.
    miton.shutdown();
    let (st_down, _hdrs_down, body_down) = raw_http_call(
        axon2.port(),
        "POST",
        "/v1/chat/completions",
        &[("Content-Type", "application/json")],
        &chat_req,
    );
    assert_eq!(st_down, 503);
    let down_json: Value = serde_json::from_slice(&body_down).unwrap();
    assert_eq!(down_json["error"]["code"], "miton_unreachable");

    let (st_ah, _, _) = raw_http_call(axon2.port(), "GET", "/health", &[], &[]);
    assert_eq!(st_ah, 200);

    // 5. Restart Miton on the SAME port -> Axon auto-recovers without restarting Axon!
    let miton2 = MockMiton::start(miton_port, "shared-miton-bearer-token", Arc::clone(&shared_hits));

    let (st_rec, _, body_rec) = raw_http_call(
        axon2.port(),
        "POST",
        "/v1/chat/completions",
        &[("Content-Type", "application/json")],
        &chat_req,
    );
    assert_eq!(st_rec, 200);
    let rec_json: Value = serde_json::from_slice(&body_rec).unwrap();
    assert_eq!(rec_json["x_miton_slot_id"], "miton-slot-1");
    assert_eq!(miton2.chat_hits.load(Ordering::Acquire), 2);

    drop(axon2);
    miton2.shutdown();
}
