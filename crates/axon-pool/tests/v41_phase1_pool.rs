use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use axon_pool::config::{BillingKind, EffortLevel, PoolTier, PrivacyMode, RunMode};
use axon_pool::{
    AdmissionCheck, CliAccountConfig, CliDriver, CostTier, DispatchRequest, EndpointConfig,
    PoolConfig, PoolLedger, PoolScheduler, WriterDispatchRequest,
};
use axon_router::{
    RISK_CONTROL_24H_COOLDOWN_MS, SHORT_HARD_FAILURE_COOLDOWN_MS, TaskRisk, V41RoutingRequest,
    compute_aimd_concurrency_cap,
};

fn disabled_cli_driver() -> CliDriver {
    CliDriver::with_paths(PathBuf::from("node"), None)
}

fn make_endpoint(
    id: &str,
    family: &str,
    model: &str,
    pool_tier: PoolTier,
    billing: BillingKind,
    is_relay: bool,
) -> EndpointConfig {
    EndpointConfig {
        id: id.to_string(),
        display_name: id.to_string(),
        enabled: true,
        family: family.to_string(),
        base_url: format!("https://{id}.example.com/v1"),
        api_key_env: None,
        model: model.to_string(),
        cost_tier: match billing {
            BillingKind::FreeCredits => CostTier::FreePool,
            BillingKind::PackageCredits | BillingKind::Payg => match pool_tier {
                PoolTier::Workhorse => CostTier::PaidLow,
                PoolTier::Reasoning => CostTier::PaidMid,
                PoolTier::Apex => CostTier::PaidHigh,
            },
        },
        pool_tier: Some(pool_tier),
        billing: Some(billing),
        is_relay,
        ..EndpointConfig::default()
    }
}

#[test]
fn legacy_pool_toml_compat() {
    let raw = r#"
schema_version = 1

[policy]
max_cost_tier = "free_pool"
max_global_concurrency = 4
max_cli_concurrency = 2

[[endpoints]]
id = "ep-free"
display_name = "Legacy Free"
family = "deepseek"
base_url = "https://api.example.com/v1"
model = "deepseek-chat"
cost_tier = "free_pool"
max_concurrency = 2

[[endpoints]]
id = "ep-mid"
display_name = "Legacy Paid Mid"
family = "openai"
base_url = "https://api.openai.com/v1"
model = "gpt-5"
cost_tier = "paid_mid"
max_concurrency = 2

[[cli_accounts]]
account = "acc1"
display_name = "Gemini CLI"
model = "gemini-3-flash"
max_concurrency = 2
"#;

    let cfg: PoolConfig = toml::from_str(raw).expect("parse legacy pool.toml");
    cfg.validate().expect("validate legacy pool.toml");

    assert_eq!(cfg.mission.run_mode, RunMode::Auto);
    assert_eq!(cfg.mission.privacy_mode, PrivacyMode::Standard);
    assert_eq!(cfg.mission.daily_budget_units, 1000);

    let ep_free = &cfg.endpoints[0];
    assert_eq!(ep_free.effective_pool_tier(), PoolTier::Workhorse);
    assert_eq!(ep_free.effective_billing(), BillingKind::FreeCredits);
    assert_eq!(ep_free.effective_family(), "deepseek");
    assert_eq!(
        ep_free.effort_tier_entries(),
        vec![(EffortLevel::Medium, "deepseek-chat".to_string())]
    );

    let ep_mid = &cfg.endpoints[1];
    assert_eq!(ep_mid.effective_pool_tier(), PoolTier::Reasoning);
    assert_eq!(ep_mid.effective_billing(), BillingKind::Payg);
    assert_eq!(ep_mid.effective_family(), "openai");

    let cli = &cfg.cli_accounts[0];
    assert_eq!(cli.effective_pool_tier(), PoolTier::Workhorse);
    assert_eq!(cli.effective_billing(), BillingKind::FreeCredits);
    assert_eq!(cli.effective_family(), "gemini");
    assert_eq!(
        cli.effort_tier_entries(),
        vec![(EffortLevel::Medium, "gemini-3-flash".to_string())]
    );
}

#[test]
fn v41_effort_tiers_parsing_and_rejection() {
    let valid_toml = r#"
schema_version = 1

[[endpoints]]
id = "ep-tiered"
family = "openai"
base_url = "https://api.example.com/v1"
model = "gpt-5-medium"
pool_tier = "reasoning"
billing = "package_credits"
[endpoints.effort_tiers]
max = "gpt-5-max"
low = "gpt-5-low"
high = "gpt-5-high"
medium = "gpt-5-medium"

[[cli_accounts]]
account = "cli-tiered"
model = "gemini-3-pro"
[cli_accounts.effort_tiers]
high = "gemini-3-pro-high"
low = "gemini-3-flash-low"
"#;

    let cfg: PoolConfig = toml::from_str(valid_toml).expect("parse v4.1 effort_tiers");
    cfg.validate().expect("valid effort_tiers must pass");

    assert_eq!(
        cfg.endpoints[0].effort_tier_entries(),
        vec![
            (EffortLevel::Low, "gpt-5-low".to_string()),
            (EffortLevel::Medium, "gpt-5-medium".to_string()),
            (EffortLevel::High, "gpt-5-high".to_string()),
            (EffortLevel::Max, "gpt-5-max".to_string()),
        ]
    );
    assert_eq!(
        cfg.cli_accounts[0].effort_tier_entries(),
        vec![
            (EffortLevel::Low, "gemini-3-flash-low".to_string()),
            (EffortLevel::High, "gemini-3-pro-high".to_string()),
        ]
    );

    let invalid_key_toml = r#"
schema_version = 1

[[endpoints]]
id = "ep-bad-key"
family = "openai"
base_url = "https://api.example.com/v1"
model = "gpt-5"
[endpoints.effort_tiers]
ultra = "gpt-5-ultra"
"#;
    let bad_key_cfg: PoolConfig = toml::from_str(invalid_key_toml).expect("parse invalid key toml");
    assert!(
        bad_key_cfg.validate().is_err(),
        "invalid effort_tiers key `ultra` must fail validate()"
    );

    let blank_val_toml = r#"
schema_version = 1

[[cli_accounts]]
account = "cli-blank"
model = "gemini-3-pro"
[cli_accounts.effort_tiers]
high = "   "
"#;
    let blank_val_cfg: PoolConfig = toml::from_str(blank_val_toml).expect("parse blank value toml");
    assert!(
        blank_val_cfg.validate().is_err(),
        "blank effort_tiers value must fail validate()"
    );
}

#[test]
fn evaluate_v41_routing_non_inverted_and_high_risk() {
    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::PaidHigh;
    cfg.endpoints = vec![
        make_endpoint(
            "apex-payg",
            "anthropic",
            "claude-opus",
            PoolTier::Apex,
            BillingKind::Payg,
            false,
        ),
        make_endpoint(
            "reason-payg",
            "openai",
            "o3-payg",
            PoolTier::Reasoning,
            BillingKind::Payg,
            false,
        ),
        make_endpoint(
            "reason-pkg",
            "openai",
            "o3-pkg",
            PoolTier::Reasoning,
            BillingKind::PackageCredits,
            false,
        ),
        make_endpoint(
            "reason-free",
            "gemini",
            "gemini-pro-free",
            PoolTier::Reasoning,
            BillingKind::FreeCredits,
            false,
        ),
        make_endpoint(
            "work-pkg",
            "deepseek",
            "ds-pkg",
            PoolTier::Workhorse,
            BillingKind::PackageCredits,
            false,
        ),
        make_endpoint(
            "work-free",
            "deepseek",
            "ds-free",
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
            false,
        ),
    ];

    let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
    let scheduler =
        PoolScheduler::with_cli_driver(cfg, ledger, disabled_cli_driver()).expect("scheduler");
    let now_ms = 1_700_000_000_000;

    let std_req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Max,
        privacy_mode: PrivacyMode::Standard,
        payg_authorized: true,
        apex_authorized: true,
        ..V41RoutingRequest::default()
    };
    let std_decision = scheduler.evaluate_v41_routing(&std_req, now_ms);
    let std_order: Vec<&str> = std_decision
        .ranked
        .iter()
        .map(|s| s.slot_id.as_str())
        .collect();
    assert_eq!(
        std_order,
        vec![
            "work-free",
            "work-pkg",
            "reason-free",
            "reason-pkg",
            "reason-payg",
            "apex-payg",
        ]
    );

    for risk in [TaskRisk::HighRisk, TaskRisk::Planner] {
        let req = V41RoutingRequest {
            task_risk: risk,
            run_mode: RunMode::Max,
            privacy_mode: PrivacyMode::Standard,
            payg_authorized: true,
            apex_authorized: true,
            ..V41RoutingRequest::default()
        };
        let decision = scheduler.evaluate_v41_routing(&req, now_ms);
        let ranked_ids: Vec<&str> = decision.ranked.iter().map(|s| s.slot_id.as_str()).collect();
        assert_eq!(
            ranked_ids,
            vec!["reason-free", "reason-pkg", "reason-payg", "apex-payg"]
        );
        assert!(
            decision
                .skipped
                .iter()
                .any(|s| s.slot_id == "work-free" && s.reason.contains("below_min_pool_tier"))
        );
        assert!(
            decision
                .skipped
                .iter()
                .any(|s| s.slot_id == "work-pkg" && s.reason.contains("below_min_pool_tier"))
        );
    }
}

#[test]
fn official_only_no_relay_filtering() {
    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::PaidHigh;
    cfg.endpoints = vec![
        make_endpoint(
            "relay-free",
            "openai",
            "gpt-5-mini",
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
            true,
        ),
        make_endpoint(
            "official-pkg",
            "openai",
            "gpt-5-mini",
            PoolTier::Workhorse,
            BillingKind::PackageCredits,
            false,
        ),
    ];

    let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
    let scheduler =
        PoolScheduler::with_cli_driver(cfg, ledger, disabled_cli_driver()).expect("scheduler");
    let now_ms = 1_700_000_000_000;

    let req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        privacy_mode: PrivacyMode::OfficialOnlyNoRelay,
        ..V41RoutingRequest::default()
    };
    let decision = scheduler.evaluate_v41_routing(&req, now_ms);
    assert_eq!(
        decision.selected().map(|s| s.slot_id.as_str()),
        Some("official-pkg")
    );
    assert!(
        decision
            .skipped
            .iter()
            .any(|s| { s.slot_id == "relay-free" && s.reason == "privacy_official_only_no_relay" })
    );
}

#[test]
fn sqlite_24h_cooldown_persists_across_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("pool.db");
    let now_ms = 1_700_000_000_000;

    {
        let ledger = PoolLedger::open(&db_path).expect("open temp ledger");
        ledger
            .record_slot_long_cooldown(
                "cli:acc1",
                "risk_control_24h",
                "RISK_24H",
                now_ms + RISK_CONTROL_24H_COOLDOWN_MS,
                now_ms,
            )
            .expect("record 24h cooldown");
    }

    let cfg = PoolConfig {
        cli_accounts: vec![CliAccountConfig {
            account: "acc1".to_string(),
            display_name: "Account 1".to_string(),
            enabled: true,
            model: "gemini-3-flash".to_string(),
            max_concurrency: 2,
            ..CliAccountConfig::default()
        }],
        endpoints: vec![make_endpoint(
            "fallback-ep",
            "deepseek",
            "ds-free",
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
            false,
        )],
        ..Default::default()
    };

    let reopened_ledger = PoolLedger::open(&db_path).expect("reopen temp ledger");
    let scheduler = PoolScheduler::with_cli_driver(cfg, reopened_ledger, disabled_cli_driver())
        .expect("reopened scheduler");

    let t0 = Instant::now();
    let decision = scheduler.evaluate_v41_routing(&V41RoutingRequest::default(), now_ms + 1_000);
    let elapsed = t0.elapsed();

    assert!(
        elapsed < Duration::from_millis(250),
        "SQLite 24h cooldown bypass took too long: {elapsed:?}"
    );
    assert_eq!(
        decision.selected().map(|s| s.slot_id.as_str()),
        Some("fallback-ep")
    );
    let skipped_cli = decision
        .skipped
        .iter()
        .find(|s| s.slot_id == "cli:acc1")
        .expect("cli:acc1 must be skipped");
    assert!(
        skipped_cli.reason.contains("risk_control_24h"),
        "expected risk_control_24h skip reason, got `{}`",
        skipped_cli.reason
    );
}

#[test]
fn two_strike_hard_failure_applies_15m_cooldown() {
    let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
    let now_ms = 1_700_000_000_000;

    let (streak1, cooldown1) = ledger
        .record_slot_hard_failure("cli:acc1", "EMPTY_OUTPUT", now_ms)
        .expect("first hard failure");
    assert_eq!(streak1, 1);
    assert_eq!(cooldown1, 0);

    let health1 = ledger.load_slot_health().expect("load health after 1st");
    let h1 = health1.get("cli:acc1").expect("slot health 1");
    assert_eq!(h1.hard_failure_streak, 1);
    assert_eq!(h1.cooldown_until_ms, 0);

    let (streak2, cooldown2) = ledger
        .record_slot_hard_failure("cli:acc1", "EMPTY_OUTPUT", now_ms + 100)
        .expect("second hard failure");
    assert_eq!(streak2, 2);
    assert!(cooldown2 >= now_ms + 100 + SHORT_HARD_FAILURE_COOLDOWN_MS);

    let health2 = ledger.load_slot_health().expect("load health after 2nd");
    let h2 = health2.get("cli:acc1").expect("slot health 2");
    assert_eq!(h2.hard_failure_streak, 2);
    assert_eq!(h2.cooldown_reason.as_deref(), Some("short_hard_failure"));
    assert!(h2.cooldown_until_ms >= now_ms + 100 + SHORT_HARD_FAILURE_COOLDOWN_MS);

    ledger
        .record_slot_aimd_state("cli:acc1", 1, Some(12), Some(1800), now_ms + 200)
        .expect("persist aimd cap");
    ledger
        .record_slot_ok("cli:acc1", now_ms + 300)
        .expect("record slot ok");

    let health3 = ledger.load_slot_health().expect("load health after ok");
    let h3 = health3.get("cli:acc1").expect("slot health 3");
    assert_eq!(h3.hard_failure_streak, 0);
    assert_eq!(h3.cooldown_reason, None);
    assert_eq!(h3.aimd_concurrency_cap, Some(1));
}

#[test]
fn persisted_aimd_cap_enforcement() {
    let cfg = PoolConfig {
        cli_accounts: vec![CliAccountConfig {
            account: "acc1".to_string(),
            display_name: "Account 1".to_string(),
            enabled: true,
            model: "gemini-3-flash".to_string(),
            max_concurrency: 3,
            ..CliAccountConfig::default()
        }],
        ..Default::default()
    };

    let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
    let now_ms = 1_700_000_000_000;
    ledger
        .record_slot_aimd_state("cli:acc1", 1, Some(10), Some(1500), now_ms)
        .expect("persist aimd state");
    let degraded_health = ledger.load_slot_health().expect("load degraded health");

    let scheduler =
        PoolScheduler::with_cli_driver(cfg, ledger, disabled_cli_driver()).expect("scheduler");

    assert_eq!(
        scheduler.effective_cli_concurrency("acc1", &degraded_health),
        1
    );

    // No AIMD override -> full configured max_concurrency (3).
    assert_eq!(
        scheduler.effective_cli_concurrency("acc1", &BTreeMap::new()),
        3
    );

    // Additive recovery when healthy and quota > 25%: 1 -> 2 -> 3.
    let step1 = compute_aimd_concurrency_cap(Some(1), 3, Some(60), false, true);
    let step2 = compute_aimd_concurrency_cap(Some(step1), 3, Some(60), false, true);
    assert_eq!(step1, 2);
    assert_eq!(step2, 3);
}

#[test]
fn dual_lane_anti_starvation() {
    let mut cfg = PoolConfig::default();
    cfg.policy.max_global_concurrency = 4;
    cfg.policy.host_guard_enabled = false;
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.endpoints = vec![EndpointConfig {
        id: "writer-http".to_string(),
        display_name: "Writer HTTP".to_string(),
        enabled: true,
        family: "deepseek".to_string(),
        base_url: "https://api.example.com/v1".to_string(),
        api_key_env: None,
        model: "deepseek-chat".to_string(),
        cost_tier: CostTier::FreePool,
        max_concurrency: 4,
        supports_tools: true,
        ..EndpointConfig::default()
    }];

    let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
    let scheduler =
        PoolScheduler::with_cli_driver(cfg, ledger, disabled_cli_driver()).expect("scheduler");

    assert_eq!(scheduler.effective_fast_lane_reserved(), 2);
    assert_eq!(scheduler.effective_batch_cap(), 2);

    let now_ms = 1_700_000_000_000;
    let writer_req = WriterDispatchRequest::simple(
        "w-req",
        "edit file",
        vec!["src/lib.rs".to_string()],
        CostTier::FreePool,
    );
    let ro_req = DispatchRequest::simple("readonly prompt", CostTier::FreePool);

    let w1 = scheduler
        .try_reserve_writer_permit(&writer_req, now_ms)
        .expect("1st writer permit");
    let w2 = scheduler
        .try_reserve_writer_permit(&writer_req, now_ms)
        .expect("2nd writer permit");
    assert_eq!(scheduler.effective_batch_in_flight(), 2);

    let w3 = scheduler.try_reserve_writer_permit(&writer_req, now_ms);
    assert_eq!(w3.unwrap_err(), AdmissionCheck::BusyWaitable);

    // Fast-lane reserved slots remain available for readonly dispatches.
    let r1 = scheduler
        .try_reserve_readonly_permit(&ro_req, now_ms)
        .expect("1st fast-lane readonly permit");
    let r2 = scheduler
        .try_reserve_readonly_permit(&ro_req, now_ms)
        .expect("2nd fast-lane readonly permit");

    // All 4 global slots are now occupied.
    let r3 = scheduler.try_reserve_readonly_permit(&ro_req, now_ms);
    assert_eq!(r3.unwrap_err(), AdmissionCheck::BusyWaitable);

    drop((r1, r2, w1, w2));
    assert_eq!(scheduler.effective_batch_in_flight(), 0);
}
