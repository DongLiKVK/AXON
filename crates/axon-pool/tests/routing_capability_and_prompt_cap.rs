//! Integration tests for W1-D: CLI readonly 64 KiB prompt cap relaxation,
//! automatic large-prompt avoidance (skip CLI -> HTTP), and semantic capability-tier routing.
//!
//! External host script audit (verified 2026-12-27, NOT modified by W1-D):
//! - `C:\Users\Administrator\.dsh\skills\gemini-dispatch\protocol.mjs` line 26 still enforces
//!   an independent 16 KiB cap for readonly `task` (`const maxBytes = action === 'write' ? 65536 : 16384;`).
//! - `C:\Users\Administrator\.dsh\skills\gemini-dispatch\dispatch.mjs` line 241 caps total stdin
//!   at 100,000 bytes, which accommodates a 64 KiB JSON-encoded prompt once `protocol.mjs` is updated.
//!
//! The Rust-side `cli_driver` constant `CLI_READONLY_MAX_PROMPT_BYTES` is now aligned to `65_536`.

use std::sync::atomic::AtomicBool;

use axon_pool::cli_driver::{CLI_READONLY_MAX_PROMPT_BYTES, resolve_node_exe, validate_cli_prompt};
use axon_pool::config::{CliAccountConfig, CostTier, EndpointConfig, PoolConfig};
use axon_pool::ledger::PoolLedger;
use axon_pool::{CliDriver, DispatchRequest, PoolScheduler};
use axon_provider::mockllm::{MockLlmServer, MockStep, MockUsage};
use axon_router::{BillingKind, PoolTier, RunMode, TaskRisk, V41RoutingRequest};
use tempfile::TempDir;

fn mock_chat_step(reply: &str) -> MockStep {
    MockStep::OpenAiChat {
        model: "mock-model".into(),
        stream: false,
        chunks: vec![reply.into()],
        reasoning: None,
        tool_calls: vec![],
        usage: Some(MockUsage {
            prompt_tokens: 16,
            completion_tokens: 4,
            cached_tokens: 0,
        }),
        truncate_after_chunks: None,
        delay_before_first_byte_ms: 0,
    }
}

fn make_cli_account(account: &str, rank: i32) -> CliAccountConfig {
    CliAccountConfig {
        account: account.into(),
        display_name: account.into(),
        enabled: true,
        model: "gemini-4-neon-low".into(),
        isolation: "readonly".into(),
        max_concurrency: 1,
        rank,
        pool_tier: Some(PoolTier::Workhorse),
        billing: Some(BillingKind::FreeCredits),
        ..CliAccountConfig::default()
    }
}

fn make_http_endpoint(id: &str, base_url: String, model: &str, rank: i32) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        enabled: true,
        family: "openai".into(),
        base_url,
        api_key_env: None,
        model: model.into(),
        cost_tier: CostTier::FreePool,
        rank,
        pool_tier: Some(PoolTier::Workhorse),
        billing: Some(BillingKind::FreeCredits),
        ..EndpointConfig::default()
    }
}

#[test]
fn validate_cli_prompt_allows_64kb_readonly_and_rejects_over_64kb() {
    assert_eq!(CLI_READONLY_MAX_PROMPT_BYTES, 65_536);
    assert!(validate_cli_prompt(&"a".repeat(CLI_READONLY_MAX_PROMPT_BYTES), false).is_ok());
    let err = validate_cli_prompt(&"a".repeat(CLI_READONLY_MAX_PROMPT_BYTES + 1), false)
        .expect_err("65537 bytes must be rejected");
    assert!(
        err.to_string().contains("65536"),
        "expected 65536 in error, got: {err}"
    );

    // Multi-byte UTF-8 boundary: "中" is 3 bytes (21_845 * 3 = 65_535 <= 65_536; 21_846 * 3 = 65_538 > 65_536).
    assert!(validate_cli_prompt(&"中".repeat(21_845), false).is_ok());
    assert!(validate_cli_prompt(&"中".repeat(21_846), false).is_err());
}

#[test]
fn large_prompt_over_64kb_avoids_cli_and_routes_to_http_in_v41_and_live_dispatch() {
    let tmp = TempDir::new().unwrap();
    let marker = tmp.path().join("cli_task_called.marker");
    let script = tmp.path().join("mock_dispatch.mjs");
    let marker_js = marker.to_string_lossy().replace('\\', "\\\\");
    std::fs::write(
        &script,
        format!(
            "import fs from 'node:fs';\n\
             const action = process.argv[2];\n\
             if (action === 'report') {{\n\
               process.stdout.write(JSON.stringify({{ ok: true, accounts: [{{ account: 'slot-a', ok: true, signedIn: true, models: ['gemini-4-neon-low'], remaining: {{ 'gemini-5h': 0.9, 'gemini-weekly': 0.9 }} }}] }}) + '\\n');\n\
             }} else {{\n\
               fs.writeFileSync('{marker_js}', String(action));\n\
               process.stdout.write(JSON.stringify({{ ok: false, error: 'TASK_SHOULD_NOT_BE_CALLED' }}) + '\\n');\n\
               process.exitCode = 1;\n\
             }}\n"
        ),
    )
    .unwrap();

    let mock = MockLlmServer::start(vec![mock_chat_step("http-fallback-ok")]).unwrap();
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    cfg.cli_accounts.push(make_cli_account("slot-a", 10));
    cfg.endpoints.push(make_http_endpoint(
        "http-free",
        mock.base_url(),
        "mock-model",
        1,
    ));

    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let sched =
        PoolScheduler::with_cli_driver(cfg, PoolLedger::open_in_memory().unwrap(), driver).unwrap();

    let v41_req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        total_dispatches: 1,
        ..Default::default()
    };

    // Exactly 64 KiB: CLI slot remains eligible and wins by rank.
    let at_cap =
        sched.evaluate_v41_routing_with_prompt_and_tier(&v41_req, 65_536, None, false, 10_000);
    assert_eq!(
        at_cap.selected().map(|s| s.slot_id.as_str()),
        Some("cli:slot-a")
    );
    assert!(!at_cap.skipped.iter().any(|s| s.slot_id == "cli:slot-a"));

    // Over 64 KiB: CLI slot is automatically skipped and HTTP slot is selected.
    let over_cap =
        sched.evaluate_v41_routing_with_prompt_and_tier(&v41_req, 65_537, None, false, 10_000);
    assert_eq!(
        over_cap.selected().map(|s| s.slot_id.as_str()),
        Some("http-free")
    );
    assert!(
        over_cap
            .skipped
            .iter()
            .any(|s| s.slot_id == "cli:slot-a" && s.reason == "prompt_bytes_exceeded:65537>65536"),
        "expected CLI skip reason in {:?}",
        over_cap.skipped
    );
    assert_eq!(sched.slot_max_prompt_bytes("cli:slot-a"), Some(65_536));
    assert_eq!(sched.slot_max_prompt_bytes("http-free"), None);

    // End-to-end live dispatch with a 70 KB prompt skips CLI without invoking `task`.
    let big_prompt = "x".repeat(70_000);
    let req = DispatchRequest::simple(big_prompt, CostTier::FreePool);
    let receipt = sched
        .dispatch_readonly(&req, &AtomicBool::new(false))
        .expect("large prompt should route to HTTP slot");
    assert_eq!(receipt.slot_id, "http-free");
    assert_eq!(receipt.text, "http-fallback-ok");
    assert!(
        !marker.exists(),
        "CLI `task` action must never be invoked for >64KB prompt"
    );
}

#[test]
fn deep_task_avoids_lan_qwen35_4b_and_e4b_in_v41_online_and_live_dispatch() {
    let mock = MockLlmServer::start(vec![mock_chat_step("coder-answer")]).unwrap();
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(make_http_endpoint(
        "lan-qwen35-4b",
        "http://127.0.0.1:1/v1".into(),
        "qwen3.5-4b",
        20,
    ));
    cfg.endpoints.push(make_http_endpoint(
        "lan-gemma-e4b",
        "http://127.0.0.1:2/v1".into(),
        "gemma-3n-e4b",
        15,
    ));
    cfg.endpoints.push(make_http_endpoint(
        "http-coder",
        mock.base_url(),
        "deepseek-chat",
        1,
    ));

    let sched = PoolScheduler::with_cli_driver(
        cfg,
        PoolLedger::open_in_memory().unwrap(),
        CliDriver::discover(None),
    )
    .unwrap();

    assert_eq!(
        sched.infer_slot_capability_tier_str("lan-qwen35-4b"),
        Some("light")
    );
    assert_eq!(
        sched.infer_slot_capability_tier_str("lan-gemma-e4b"),
        Some("light")
    );
    assert_eq!(
        sched.infer_slot_capability_tier_str("http-coder"),
        Some("standard")
    );

    let v41_req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        total_dispatches: 1,
        ..Default::default()
    };
    let dec =
        sched.evaluate_v41_routing_with_prompt_and_tier(&v41_req, 100, Some("deep"), false, 10_000);
    assert_eq!(
        dec.selected().map(|s| s.slot_id.as_str()),
        Some("http-coder")
    );
    for tiny in ["lan-qwen35-4b", "lan-gemma-e4b"] {
        assert!(
            dec.skipped.iter().any(|s| {
                s.slot_id == tiny && s.reason == "capability_tier_too_low:slot=light,required=deep"
            }),
            "expected {tiny} skipped, got {:?}",
            dec.skipped
        );
    }

    // Online routing and select_candidates avoid tiny slots for deep tasks.
    let mut deep_req = DispatchRequest::simple("design state machine", CostTier::FreePool);
    deep_req.task_profile_key = Some("deep".into());
    let online = sched.evaluate_online_openai_routing(&deep_req, 10_000);
    let ranked_ids: Vec<&str> = online.ranked.iter().map(|r| r.slot_id.as_str()).collect();
    assert_eq!(ranked_ids, vec!["http-coder"]);
    let cand_ids: Vec<&str> = sched
        .select_candidates(&deep_req, 10_000)
        .into_iter()
        .map(|e| e.id.as_str())
        .collect();
    assert_eq!(cand_ids, vec!["http-coder"]);

    // Live dispatch_readonly routes directly to http-coder.
    let receipt = sched
        .dispatch_readonly(&deep_req, &AtomicBool::new(false))
        .expect("deep task should route to http-coder");
    assert_eq!(receipt.slot_id, "http-coder");
    assert_eq!(receipt.text, "coder-answer");

    // Light / default tasks keep lan-qwen35-4b eligible.
    let mut light_req = DispatchRequest::simple("quick tag", CostTier::FreePool);
    light_req.task_profile_key = Some("light".into());
    let light_ids: Vec<&str> = sched
        .select_candidates(&light_req, 10_000)
        .into_iter()
        .map(|e| e.id.as_str())
        .collect();
    assert!(light_ids.contains(&"lan-qwen35-4b"));
    let default_req = DispatchRequest::simple("normal prompt", CostTier::FreePool);
    let default_ids: Vec<&str> = sched
        .select_candidates(&default_req, 10_000)
        .into_iter()
        .map(|e| e.id.as_str())
        .collect();
    assert!(default_ids.contains(&"lan-qwen35-4b"));
}

#[test]
fn deep_task_with_only_light_slots_explicitly_degrades_or_reports_clear_reason() {
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(make_http_endpoint(
        "lan-qwen35-4b",
        "http://127.0.0.1:1/v1".into(),
        "qwen3.5-4b",
        1,
    ));
    let sched = PoolScheduler::with_cli_driver(
        cfg,
        PoolLedger::open_in_memory().unwrap(),
        CliDriver::discover(None),
    )
    .unwrap();
    let v41_req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        total_dispatches: 1,
        ..Default::default()
    };

    // Strict mode: returns empty ranked list with explicit skip + approval reason.
    let strict =
        sched.evaluate_v41_routing_with_prompt_and_tier(&v41_req, 100, Some("deep"), false, 10_000);
    assert!(strict.ranked.is_empty());
    assert!(
        strict.skipped.iter().any(|s| {
            s.slot_id == "lan-qwen35-4b"
                && s.reason == "capability_tier_too_low:slot=light,required=deep"
        }),
        "unexpected skipped: {:?}",
        strict.skipped
    );
    assert!(
        strict
            .approval_reason
            .as_deref()
            .is_some_and(|r| r.contains("no_higher_tier_slot_for_deep_task")),
        "unexpected approval_reason: {:?}",
        strict.approval_reason
    );

    // Explicit degradation mode: falls back to lan-qwen35-4b with clear markers.
    let degraded =
        sched.evaluate_v41_routing_with_prompt_and_tier(&v41_req, 100, Some("deep"), true, 10_000);
    let picked = degraded.selected().expect("should degrade to light slot");
    assert_eq!(picked.slot_id, "lan-qwen35-4b");
    assert!(
        picked.reason.contains("capability_degraded=light")
            && picked.reason.contains("no_higher_tier_slot"),
        "unexpected reason: {}",
        picked.reason
    );
    assert!(
        degraded
            .approval_reason
            .as_deref()
            .is_some_and(|r| r.contains("capability_degraded_to_light")),
        "unexpected approval_reason: {:?}",
        degraded.approval_reason
    );

    // Live candidate selection falls back when only light slots exist.
    let mut deep_req = DispatchRequest::simple("complex prompt", CostTier::FreePool);
    deep_req.task_profile_key = Some("deep".into());
    let cand_ids: Vec<&str> = sched
        .select_candidates(&deep_req, 10_000)
        .into_iter()
        .map(|e| e.id.as_str())
        .collect();
    assert_eq!(cand_ids, vec!["lan-qwen35-4b"]);
}
