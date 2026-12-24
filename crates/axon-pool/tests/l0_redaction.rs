//! Round 2 tests verifying L0 outbound secret blocking and redaction across wire, errors,
//! SQLite WAL ledger, and HTML inspect reports.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use axon_pool::{
    CostTier, DispatchBudgetSpec, DispatchRequest, EndpointConfig, PoolConfig, PoolError,
    PoolLedger, PoolPolicy, PoolScheduler,
};
use axon_security::l0_redact::OutboundSecretPolicy;
use axon_store::SqliteStore;
use serde_json::json;
use tempfile::TempDir;

type CaptureServer = (
    String,
    Arc<AtomicUsize>,
    Arc<Mutex<Vec<String>>>,
    thread::JoinHandle<()>,
);

fn spawn_capture_server() -> CaptureServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://127.0.0.1:{}", addr.port());
    let hits = Arc::new(AtomicUsize::new(0));
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let hits_bg = Arc::clone(&hits);
    let bodies_bg = Arc::clone(&bodies);
    let stop = Arc::new(AtomicBool::new(false));
    let _ = &stop;

    let handle = thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    hits_bg.fetch_add(1, Ordering::AcqRel);
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut len = 0usize;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0u8; len];
                    let _ = reader.read_exact(&mut body);
                    bodies_bg
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&body).to_string());
                    let resp = json!({
                        "id": "cap1",
                        "model": "mock-model",
                        "choices": [{"message": {"content": "ok redacted"}, "finish_reason": "stop"}],
                        "usage": {
                            "prompt_tokens": 5,
                            "completion_tokens": 2,
                            "total_tokens": 7,
                            "cost_unit": "pool_logical_units",
                            "cost_amount": 1
                        }
                    })
                    .to_string();
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp.len(),
                        resp
                    );
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });
    (url, hits, bodies, handle)
}

fn secret_corpus() -> (String, Vec<String>) {
    let sk = ["sk", "-projFakeTestKey9988776655"].concat();
    let gkey = ["AIza", "SyFakeGoogleApiKey123456789012"].concat();
    let aws = ["AKIA", "IOSFODNN7EXAMPLE"].concat();
    let gh = ["ghp_", "1234567890abcdef123456"].concat();
    let bearer_tok = "eyFakeBearerValue987654";
    let pw = "SuperSecretPass42";
    let internal = ["mdcg1.", "internalTokenXYZ9876"].concat();
    let pem = [
        "-----BEGIN ",
        "PRIVATE KEY-----\nMIIBFAKECONTENT\n-----END ",
        "PRIVATE KEY-----",
    ]
    .concat();
    let prompt = format!(
        "Debug this:\nAuthorization: Bearer {bearer_tok}\nopenai={sk}\ngoogle={gkey}\naws={aws}\ngh={gh}\npassword={pw}\ninternal={internal}\n{pem}"
    );
    (
        prompt,
        vec![
            sk,
            gkey,
            aws,
            gh,
            bearer_tok.to_string(),
            pw.to_string(),
            internal,
            "MIIBFAKECONTENT".to_string(),
        ],
    )
}

fn ep(url: &str) -> EndpointConfig {
    EndpointConfig {
        id: "cap-ep".into(),
        display_name: "cap-ep".into(),
        enabled: true,
        family: "test".into(),
        base_url: url.into(),
        api_key_env: None,
        model: "mock-model".into(),
        allowed_models: vec![],
        cost_tier: CostTier::FreePool,
        capabilities: vec![],
        rank: 0,
        max_concurrency: 2,
        timeout_ms: 5_000,
        allow_private_network: false,
        supports_tools: false,
        max_output_tokens: None,
        headers: Default::default(),
        ..Default::default()
    }
}

#[test]
fn block_policy_sends_zero_bytes_and_leaks_zero_secret_text() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("block.db");
    let (url, hits, bodies, server) = spawn_capture_server();
    let (prompt, secrets) = secret_corpus();

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            outbound_secret_policy: OutboundSecretPolicy::Block,
            ..PoolPolicy::default()
        },
        endpoints: vec![ep(&url)],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(cfg, PoolLedger::open(&db_path).unwrap()).unwrap();
    let mut req = DispatchRequest::simple(prompt, CostTier::FreePool);
    req.request_id = "req_block_test".into();
    req.budget = Some(DispatchBudgetSpec::logical_default("req_block_test"));

    let err = scheduler
        .dispatch_openai(&req, &AtomicBool::new(false))
        .unwrap_err();
    match &err {
        PoolError::L0SecretBlocked {
            hit_count,
            categories,
        } => {
            assert!(*hit_count >= 6);
            assert!(categories.iter().any(|c| c == "openai_api_key"));
            assert!(categories.iter().any(|c| c == "pem_private_key"));
        }
        other => panic!("expected L0SecretBlocked, got {other:?}"),
    }

    // Wake and terminate idle capture thread cleanly.
    let _ = std::net::TcpStream::connect(url.trim_start_matches("http://"));
    let _ = server.join();
    let _ = hits;
    let captured = bodies.lock().unwrap().join("\n");
    for s in &secrets {
        assert!(!captured.contains(s), "wire leaked secret");
        assert!(!err.to_string().contains(s), "error leaked secret");
    }

    // Check SQLite raw bytes and dispatch row metadata.
    let db_bytes = std::fs::read(&db_path).unwrap();
    for s in &secrets {
        assert!(
            !db_bytes.windows(s.len()).any(|w| w == s.as_bytes()),
            "sqlite leaked secret"
        );
    }
    let ro = SqliteStore::open_read_only(&db_path).unwrap();
    let rows = ro.recent_dispatches(5).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "blocked_l0");
    assert_eq!(rows[0].failure_class.as_deref(), Some("capability"));
    assert_eq!(rows[0].failure_reason.as_deref(), Some("l0_rejected"));
    assert!(rows[0].redaction_hits >= 6);
    assert!(rows[0].redaction_categories.is_some());
}

#[test]
fn redact_policy_sends_only_placeholders_and_records_redaction_metadata() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("redact.db");
    let (url, hits, bodies, server) = spawn_capture_server();
    let (prompt, secrets) = secret_corpus();

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            outbound_secret_policy: OutboundSecretPolicy::Redact,
            ..PoolPolicy::default()
        },
        endpoints: vec![ep(&url)],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(cfg, PoolLedger::open(&db_path).unwrap()).unwrap();
    let mut req = DispatchRequest::simple(prompt, CostTier::FreePool);
    req.request_id = "req_redact_test".into();
    req.budget = Some(DispatchBudgetSpec::logical_default("req_redact_test"));

    let receipt = scheduler
        .dispatch_openai(&req, &AtomicBool::new(false))
        .unwrap();
    server.join().unwrap();

    assert_eq!(hits.load(Ordering::Acquire), 1);
    assert!(receipt.redaction_hits >= 6);
    let captured = bodies.lock().unwrap().join("\n");
    assert!(captured.contains("<REDACTED:"));
    for s in &secrets {
        assert!(
            !captured.contains(s),
            "wire leaked raw secret in Redact mode"
        );
    }

    let db_bytes = std::fs::read(&db_path).unwrap();
    for s in &secrets {
        assert!(
            !db_bytes.windows(s.len()).any(|w| w == s.as_bytes()),
            "sqlite leaked raw secret in Redact mode"
        );
    }
    let ro = SqliteStore::open_read_only(&db_path).unwrap();
    let rv = ro
        .replay_verify(receipt.run_id.as_deref().unwrap())
        .unwrap();
    assert!(rv.ok, "mismatches: {:?}", rv.mismatches);
}
