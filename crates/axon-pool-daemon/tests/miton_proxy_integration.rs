//! Dual-process integration tests for Axon (`axon-pool-daemon`) + standalone Miton (`miton-daemon`).
//!
//! Verifies:
//! 1. Credential-free Axon (zero API keys in Axon state_dir/secrets.toml) delegates `/v1/models`
//!    and `/v1/chat/completions` to Miton using `--miton-url` + `--miton-token-file`.
//! 2. Read-only transition proxies (`GET /v1/compute/overview`, `GET /api/endpoints`) return
//!    `X-Axon-Deprecated-Proxy: use-miton`.
//! 3. Independent Axon restart preserves Miton's `miton.db` health & dispatch ledger.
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
use axon_pool_transport::config::{CostTier, EndpointConfig, PoolConfig, save_config};
use axon_pool_transport::ledger::PoolLedger;
use axon_pool_transport::secrets::SecretStore;
use miton_daemon::{MitonOptions, start_miton_server};
use serde_json::{Value, json};
use tempfile::tempdir;

struct MockLlm {
    port: u16,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockLlm {
    fn start(required_key: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock llm");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().expect("addr").port();
        let hits = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let hits_bg = Arc::clone(&hits);
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = [0u8; 8192];
                        let n = stream.read(&mut buf).unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let expected_hdr = format!("authorization: bearer {required_key}");
                        if !req.to_ascii_lowercase().contains(&expected_hdr) {
                            let body = br#"{"error":{"message":"missing upstream key"}}"#;
                            let resp = format!(
                                "HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes());
                            let _ = stream.write_all(body);
                            continue;
                        }
                        hits_bg.fetch_add(1, Ordering::AcqRel);
                        let body = json!({
                            "id": "cmpl-dual",
                            "object": "chat.completion",
                            "model": "mock-dual-model",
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
                        .to_string();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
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
            hits,
            stop,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        let scheme = "http";
        format!("{scheme}://127.0.0.1:{}", self.port)
    }
}

impl Drop for MockLlm {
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
    let miton_dir = root.path().join("miton_state");
    let axon_dir = root.path().join("axon_state");
    fs::create_dir_all(&miton_dir).unwrap();
    fs::create_dir_all(&axon_dir).unwrap();

    let mock_llm = MockLlm::start("miton-only-upstream-key");

    // Miton owns pool.toml + secrets.toml + miton.db.
    let mut miton_cfg = PoolConfig::default();
    miton_cfg.policy.max_cost_tier = CostTier::FreePool;
    miton_cfg.endpoints.push(EndpointConfig {
        id: "miton-slot-1".to_string(),
        display_name: "Miton Slot 1".to_string(),
        enabled: true,
        family: "openai".to_string(),
        base_url: mock_llm.url(),
        api_key_env: Some("OPENAI_API_KEY".to_string()),
        model: "mock-dual-model".to_string(),
        cost_tier: CostTier::FreePool,
        allow_private_network: true,
        ..EndpointConfig::default()
    });
    save_config(&miton_dir.join("pool.toml"), &miton_cfg).expect("save miton pool.toml");
    let miton_secrets =
        SecretStore::load_or_create(miton_dir.join("secrets.toml")).expect("miton secrets");
    miton_secrets
        .set_key("OPENAI_API_KEY", "miton-only-upstream-key")
        .expect("set key in miton only");

    let token_file = axon_dir.join("miton.token");
    fs::write(&token_file, "shared-miton-bearer-token\n").expect("write token file");

    let mut miton_opts = MitonOptions::for_state_dir(miton_dir.clone(), 0);
    miton_opts.auth_token = Some("shared-miton-bearer-token".to_string());
    let miton = start_miton_server(miton_opts).expect("start miton");
    let miton_port = miton.port();
    let miton_url = miton.base_url();

    // Helper to boot credential-free Axon pointing at Miton (axon.db + empty secrets).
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
    assert_eq!(mock_llm.hits.load(Ordering::Acquire), 1);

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

    // 3. Restart Axon independently -> Miton keeps miton.db dispatch history intact.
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

    // Axon's own /health is still 200 OK.
    let (st_ah, _, _) = raw_http_call(axon2.port(), "GET", "/health", &[], &[]);
    assert_eq!(st_ah, 200);

    // 5. Restart Miton on the SAME port -> Axon auto-recovers without restarting Axon!
    let mut miton_opts_2 = MitonOptions::for_state_dir(miton_dir, miton_port);
    miton_opts_2.auth_token = Some("shared-miton-bearer-token".to_string());
    let miton2 = start_miton_server(miton_opts_2).expect("restart miton on same port");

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
    assert_eq!(mock_llm.hits.load(Ordering::Acquire), 2);

    drop(axon2);
    miton2.shutdown();
}
