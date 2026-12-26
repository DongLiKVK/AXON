//! Offline end-to-end integration tests for per-slot token usage summaries and
//! `GET /api/slots/<slotId>/ledger` on the pure-Rust Axon pool daemon.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use axon_pool::{
    CliAccountConfig, CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, DispatchFinish,
    DispatchStart, EndpointConfig, PoolConfig, PoolLedger, PoolScheduler, StageTimings,
    spawn_daemon, wall_now_ms,
};
use serde_json::Value;
use tempfile::TempDir;

const DAY_MS: u64 = 24 * 3_600_000;

fn http_get_json(port: u16, path: &str) -> (u16, Value) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).unwrap();
    stream.flush().unwrap();

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).unwrap();
    let split = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status_line = std::str::from_utf8(&resp[..split])
        .unwrap()
        .lines()
        .next()
        .unwrap();
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let json_body: Value = serde_json::from_slice(&resp[split + 4..]).unwrap();
    (code, json_body)
}

#[allow(clippy::too_many_arguments)]
fn seed_dispatch(
    ledger: &PoolLedger,
    id: &str,
    backend_kind: &str,
    slot_id: &str,
    model: &str,
    status: &str,
    created_at_ms: u64,
    latency_ms: u64,
    prompt_tokens: Option<u64>,
    cached_prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    total_tokens: Option<u64>,
) {
    ledger
        .record_start(&DispatchStart {
            request_id: id,
            backend_kind,
            slot_id,
            family: "openai",
            model,
            cost_tier: "free_pool",
            created_at_ms,
            run_id: None,
            logical_task_id: None,
            task_id: None,
            attempt_id: None,
            reservation_id: None,
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: Some("integration_test"),
            routing_snapshot_sha256: None,
            task_profile_key: None,
        })
        .unwrap();
    ledger
        .record_finish(&DispatchFinish {
            request_id: id,
            status,
            prompt_tokens,
            completion_tokens,
            total_tokens,
            cached_prompt_tokens,
            finish_reason: Some("stop"),
            cost_known: total_tokens.is_some(),
            cost_unit: None,
            cost_amount: None,
            latency_ms,
            error_code: None,
            finished_at_ms: created_at_ms + latency_ms,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            timings: StageTimings::default(),
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: Some("integration_test"),
            routing_snapshot_sha256: None,
        })
        .unwrap();
}

#[test]
fn api_jobs_and_slot_ledger_endpoint_report_accurate_usage_and_rows() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("pool.db");
    let ledger = PoolLedger::open(&db_path).unwrap();

    let now_ms = wall_now_ms();
    let today_start = now_ms.saturating_sub(2 * 3_600_000);

    // Seed HTTP slot: 1 call today, 1 call 3 days ago, 1 call 15 days ago.
    seed_dispatch(
        &ledger,
        "ds-today",
        "openai_http",
        "ep-ds",
        "deepseek-chat",
        "completed",
        today_start + 1_000,
        1_200,
        Some(1_000),
        Some(600),
        Some(250),
        Some(1_250),
    );
    seed_dispatch(
        &ledger,
        "ds-3d",
        "openai_http",
        "ep-ds",
        "deepseek-chat",
        "completed",
        today_start.saturating_sub(3 * DAY_MS),
        2_000,
        Some(2_000),
        Some(1_000),
        Some(400),
        Some(2_400),
    );
    seed_dispatch(
        &ledger,
        "ds-15d",
        "openai_http",
        "ep-ds",
        "deepseek-chat",
        "completed",
        today_start.saturating_sub(15 * DAY_MS),
        3_000,
        Some(5_000),
        Some(0),
        Some(500),
        Some(5_500),
    );

    // Seed CLI subscription slot: 2 calls today with NULL tokens.
    seed_dispatch(
        &ledger,
        "cli-1",
        "cli_readonly",
        "cli:slot-a",
        "auto",
        "completed",
        today_start + 2_000,
        5_000,
        None,
        None,
        None,
        None,
    );
    seed_dispatch(
        &ledger,
        "cli-2",
        "cli_writer",
        "cli:slot-a",
        "auto",
        "completed",
        today_start + 3_000,
        7_000,
        None,
        None,
        None,
        None,
    );

    let cfg = PoolConfig {
        endpoints: vec![EndpointConfig {
            id: "ep-ds".into(),
            display_name: "DeepSeek Test".into(),
            family: "openai".into(),
            base_url: "http://127.0.0.1:8080/v1".into(),
            model: "deepseek-chat".into(),
            cost_tier: CostTier::FreePool,
            ..EndpointConfig::default()
        }],
        cli_accounts: vec![CliAccountConfig {
            account: "slot-a".into(),
            display_name: "Slot A Test".into(),
            enabled: true,
            model: "auto".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };

    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    let opts = DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: tmp.path().join("state"),
        worktree_dir: tmp.path().join("state").join("worktrees"),
        config_path: tmp.path().join("pool.toml"),
        db_path,
        allow_writer: false,
        probe_on_start: false,
        inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: None,
    };
    let handle = spawn_daemon(opts, scheduler).unwrap();
    let port = handle.port();

    // 1. /api/jobs exposes slots.slotUsage across all three windows.
    let (code, jobs) = http_get_json(
        port,
        &format!("/api/jobs?limit=20&todayStartMs={today_start}"),
    );
    assert_eq!(code, 200);
    let ds_usage = &jobs["slots"]["slotUsage"]["ep-ds"];
    assert_eq!(ds_usage["today"]["calls"], 1);
    assert_eq!(ds_usage["today"]["totalTokens"], 1_250);
    assert_eq!(ds_usage["today"]["cachedPromptTokens"], 600);
    assert_eq!(ds_usage["today"]["tokenKnownCalls"], 1);
    assert_eq!(ds_usage["last7d"]["calls"], 2);
    assert_eq!(ds_usage["last7d"]["totalTokens"], 3_650);
    assert_eq!(ds_usage["allTime"]["calls"], 3);
    assert_eq!(ds_usage["allTime"]["totalTokens"], 9_150);

    let cli_usage = &jobs["slots"]["slotUsage"]["cli:slot-a"];
    assert_eq!(cli_usage["today"]["calls"], 2);
    assert_eq!(cli_usage["today"]["tokenKnownCalls"], 0);
    assert_eq!(cli_usage["today"]["totalTokens"], 0);

    // 2. /api/slots/ep-ds/ledger?window=all returns summary + newest-first rows.
    let (code, ep_all) = http_get_json(port, "/api/slots/ep-ds/ledger?window=all&limit=10");
    assert_eq!(code, 200);
    assert_eq!(ep_all["ok"], true);
    assert_eq!(ep_all["displayName"], "DeepSeek Test");
    assert_eq!(ep_all["slotKind"], "endpoint");
    assert_eq!(ep_all["summary"]["totalTokens"], 9_150);
    let ep_entries = ep_all["entries"].as_array().unwrap();
    assert_eq!(ep_entries.len(), 3);
    assert_eq!(ep_entries[0]["jobId"], "ds-today");
    assert_eq!(ep_entries[1]["jobId"], "ds-3d");
    assert_eq!(ep_entries[2]["jobId"], "ds-15d");

    // 3. /api/slots/ep-ds/ledger?window=today&sinceMs=... filters to 1 row.
    let (code, ep_today) = http_get_json(
        port,
        &format!("/api/slots/ep-ds/ledger?window=today&sinceMs={today_start}&limit=10"),
    );
    assert_eq!(code, 200);
    assert_eq!(ep_today["summary"]["totalTokens"], 1_250);
    assert_eq!(ep_today["entries"].as_array().unwrap().len(), 1);

    // 4. Percent-encoded CLI slot ID `cli%3Aslot-a` decodes cleanly.
    let (code, cli_all) = http_get_json(port, "/api/slots/cli%3Aslot-a/ledger?window=all&limit=10");
    assert_eq!(code, 200);
    assert_eq!(cli_all["slotId"], "cli:slot-a");
    assert_eq!(cli_all["displayName"], "Slot A Test");
    assert_eq!(cli_all["slotKind"], "cli");
    assert_eq!(cli_all["summary"]["calls"], 2);
    assert_eq!(cli_all["summary"]["tokenKnownCalls"], 0);
    assert_eq!(cli_all["entries"].as_array().unwrap().len(), 2);

    // 5. Invalid traversal slot ID is rejected with 400.
    let (code, _) = http_get_json(port, "/api/slots/%2E%2E/ledger");
    assert_eq!(code, 400);
}
