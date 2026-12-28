use super::*;

#[test]
fn pool_policy_defaults() {
    let policy = PoolPolicy::default();
    assert_eq!(policy.max_global_concurrency, 6);
    assert_eq!(policy.max_cli_concurrency, 6);
    assert_eq!(policy.max_queue_depth, 32);
    assert_eq!(policy.queue_wait_ms, 120_000);
    assert_eq!(policy.max_http_writer_turns, 8);
    assert!(policy.max_writer_concurrency.is_none());
    assert!(policy.host_guard_enabled);
    assert_eq!(policy.host_max_cpu_percent, 90);
    assert_eq!(policy.host_max_memory_percent, 90);
    assert_eq!(policy.host_min_free_memory_mb, 1024);
    assert_eq!(policy.host_resume_hysteresis_percent, 8);
    assert_eq!(policy.host_probe_interval_ms, 2000);
    assert_eq!(policy.host_writer_ram_mb, 1024);
}

#[test]
fn host_guard_policy_validation_and_conversion() {
    let valid_toml = r#"
        [policy]
        host_guard_enabled = false
        host_max_cpu_percent = 85
        host_max_memory_percent = 88
        host_min_free_memory_mb = 2048
        host_resume_hysteresis_percent = 10
        host_probe_interval_ms = 5000
        host_writer_ram_mb = 512
    "#;
    let cfg: PoolConfig = toml::from_str(valid_toml).expect("parse valid host guard config");
    cfg.validate().expect("valid host guard policy should pass");

    assert_eq!(
        cfg.policy.host_guard_policy(),
        crate::host_guard::HostGuardPolicy {
            enabled: false,
            resource_profile: crate::host_guard::ResourceProfile::Balanced,
            max_cpu_percent: 85,
            max_memory_percent: 88,
            min_free_memory_mb: 2048,
            resume_hysteresis_percent: 10,
            writer_ram_mb: 512,
        }
    );

    for bad_cpu in [49u8, 99] {
        let mut bad = cfg.clone();
        bad.policy.host_max_cpu_percent = bad_cpu;
        let err = bad
            .validate()
            .expect_err("out-of-range host_max_cpu_percent must fail");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(msg, "policy.host_max_cpu_percent must be in 50..=98");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    for bad_mem in [49u8, 99] {
        let mut bad = cfg.clone();
        bad.policy.host_max_memory_percent = bad_mem;
        let err = bad
            .validate()
            .expect_err("out-of-range host_max_memory_percent must fail");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(msg, "policy.host_max_memory_percent must be in 50..=98");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    for bad_hyst in [0u8, 26] {
        let mut bad = cfg.clone();
        bad.policy.host_resume_hysteresis_percent = bad_hyst;
        let err = bad
            .validate()
            .expect_err("out-of-range host_resume_hysteresis_percent must fail");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(
                    msg,
                    "policy.host_resume_hysteresis_percent must be in 1..=25"
                );
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    for bad_interval in [499u64, 30_001] {
        let mut bad = cfg.clone();
        bad.policy.host_probe_interval_ms = bad_interval;
        let err = bad
            .validate()
            .expect_err("out-of-range host_probe_interval_ms must fail");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(msg, "policy.host_probe_interval_ms must be in 500..=30000");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    let mut bad_ram = cfg.clone();
    bad_ram.policy.host_writer_ram_mb = 127;
    let err = bad_ram
        .validate()
        .expect_err("host_writer_ram_mb < 128 must fail");
    match err {
        PoolError::InvalidConfig(msg) => {
            assert_eq!(msg, "policy.host_writer_ram_mb must be >= 128");
        }
        other => panic!("expected InvalidConfig, got {other:?}"),
    }
}

#[test]
fn http_writer_policy_validation_and_endpoint_writer_capable() {
    let valid_toml = r#"
        [policy]
        max_http_writer_turns = 12
        max_writer_concurrency = 4

        [[endpoints]]
        id = "ep-ready"
        family = "openai"
        base_url = "https://api.example.com/v1"
        model = "gpt-5"
        supports_tools = true

        [[endpoints]]
        id = "ep-no-tools"
        family = "openai"
        base_url = "https://api.example.com/v1"
        model = "gpt-5"

        [[endpoints]]
        id = "ep-disabled"
        family = "openai"
        base_url = "https://api.example.com/v1"
        model = "gpt-5"
        enabled = false
        supports_tools = true
    "#;
    let cfg: PoolConfig = toml::from_str(valid_toml).expect("parse valid http writer config");
    assert_eq!(cfg.policy.max_http_writer_turns, 12);
    assert_eq!(cfg.policy.max_writer_concurrency, Some(4));
    cfg.validate()
        .expect("valid http writer policy should pass");

    assert!(cfg.endpoints[0].writer_capable());
    assert!(!cfg.endpoints[1].writer_capable());
    assert!(!cfg.endpoints[2].writer_capable());

    for bad_turns in [0usize, 33] {
        let mut bad = cfg.clone();
        bad.policy.max_http_writer_turns = bad_turns;
        let err = bad
            .validate()
            .expect_err("out-of-range max_http_writer_turns must fail");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(msg, "policy.max_http_writer_turns must be in 1..=32");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    let zero_concurrency_toml = r#"
        [policy]
        max_writer_concurrency = 0
    "#;
    let bad_conc: PoolConfig =
        toml::from_str(zero_concurrency_toml).expect("parse zero max_writer_concurrency");
    assert_eq!(bad_conc.policy.max_writer_concurrency, Some(0));
    let err = bad_conc
        .validate()
        .expect_err("max_writer_concurrency = 0 must fail");
    match err {
        PoolError::InvalidConfig(msg) => {
            assert_eq!(msg, "policy.max_writer_concurrency must be >= 1");
        }
        other => panic!("expected InvalidConfig, got {other:?}"),
    }
}

#[test]
fn cli_account_max_concurrency_toml_and_validation() {
    let default_toml = r#"
        [[cli_accounts]]
        account = "acct-default"
        model = "gemini-4-neon-low"
    "#;
    let cfg: PoolConfig = toml::from_str(default_toml).expect("parse default max_concurrency");
    assert_eq!(cfg.cli_accounts.len(), 1);
    assert_eq!(cfg.cli_accounts[0].max_concurrency, 2);
    cfg.validate()
        .expect("default max_concurrency should validate");

    let explicit_toml = r#"
        [[cli_accounts]]
        account = "acct-three"
        model = "gemini-4-neon-low"
        max_concurrency = 3
    "#;
    let cfg: PoolConfig = toml::from_str(explicit_toml).expect("parse explicit max_concurrency");
    assert_eq!(cfg.cli_accounts[0].max_concurrency, 3);
    cfg.validate().expect("max_concurrency = 3 should validate");

    let zero_toml = r#"
        [[cli_accounts]]
        account = "acct-zero"
        model = "gemini-4-neon-low"
        max_concurrency = 0
    "#;
    let cfg: PoolConfig = toml::from_str(zero_toml).expect("parse zero max_concurrency");
    assert_eq!(cfg.cli_accounts[0].max_concurrency, 0);
    let err = cfg
        .validate()
        .expect_err("max_concurrency = 0 must be rejected");
    match err {
        PoolError::InvalidConfig(msg) => {
            assert_eq!(msg, "cli account `acct-zero` max_concurrency must be >= 1");
        }
        other => panic!("expected InvalidConfig, got {other:?}"),
    }
}

fn sample_v41_config() -> PoolConfig {
    let toml_src = r#"
        [mission]
        run_mode = "economy"
        privacy_mode = "official_only_no_relay"
        daily_budget_units = 2500
        fast_lane_reserved_slots = 1

        [roles]
        planner_preferred = ["ep-apex"]
        reviewer_preferred = ["cli-claude"]

        [[endpoints]]
        id = "ep-apex"
        family = "openai"
        base_url = "https://api.example.com/v1"
        model = "gpt-5"
        cost_tier = "paid_high"
        is_relay = true
        [endpoints.effort_tiers]
        high = "gpt-5-high"
        low = "gpt-5-low"

        [[cli_accounts]]
        account = "cli-claude"
        model = "claude-sonnet-4"
        [cli_accounts.effort_tiers]
        max = "claude-opus-4"
        medium = "claude-sonnet-4"
    "#;
    let parsed: PoolConfig = toml::from_str(toml_src).expect("parse v4.1 config");
    parsed.validate().expect("valid v4.1 config");
    parsed
}

#[test]
fn v41_config_defaults_and_helpers() {
    let cfg = PoolConfig::default();
    assert_eq!(cfg.mission.run_mode, RunMode::Auto);
    assert_eq!(cfg.mission.privacy_mode, PrivacyMode::Standard);
    assert_eq!(cfg.mission.daily_budget_units, 1000);
    assert_eq!(cfg.mission.fast_lane_reserved_slots, None);
    assert!(cfg.roles.planner_preferred.is_empty());
    assert!(cfg.roles.reviewer_preferred.is_empty());

    let ep_default = EndpointConfig::default();
    assert!(ep_default.enabled);
    assert_eq!(ep_default.max_concurrency, 2);
    assert_eq!(ep_default.timeout_ms, 60_000);
    assert_eq!(ep_default.effective_pool_tier(), PoolTier::Workhorse);
    assert_eq!(ep_default.effective_billing(), BillingKind::FreeCredits);
    assert!(!ep_default.is_relay);

    let cli_default = CliAccountConfig::default();
    assert!(cli_default.enabled);
    assert_eq!(cli_default.isolation, "worktree");
    assert_eq!(cli_default.max_concurrency, 2);
    assert_eq!(cli_default.effective_pool_tier(), PoolTier::Workhorse);
    assert_eq!(cli_default.effective_billing(), BillingKind::FreeCredits);
    assert_eq!(cli_default.effective_family(), "cli");

    let parsed = sample_v41_config();
    assert_eq!(parsed.mission.run_mode, RunMode::Economy);
    assert_eq!(
        parsed.mission.privacy_mode,
        PrivacyMode::OfficialOnlyNoRelay
    );
    assert_eq!(parsed.mission.daily_budget_units, 2500);
    assert_eq!(parsed.mission.fast_lane_reserved_slots, Some(1));
    assert_eq!(parsed.roles.planner_preferred, vec!["ep-apex"]);
    assert_eq!(parsed.roles.reviewer_preferred, vec!["cli-claude"]);

    let ep = &parsed.endpoints[0];
    assert_eq!(ep.effective_pool_tier(), PoolTier::Apex);
    assert_eq!(ep.effective_billing(), BillingKind::Payg);
    assert_eq!(ep.effective_family(), "openai");
    assert!(ep.is_relay);
    assert_eq!(
        ep.effort_tier_entries(),
        vec![
            (EffortLevel::Low, "gpt-5-low".to_owned()),
            (EffortLevel::High, "gpt-5-high".to_owned()),
        ]
    );

    let cli = &parsed.cli_accounts[0];
    assert_eq!(cli.effective_family(), "anthropic");
    assert_eq!(
        cli.effort_tier_entries(),
        vec![
            (EffortLevel::Medium, "claude-sonnet-4".to_owned()),
            (EffortLevel::Max, "claude-opus-4".to_owned()),
        ]
    );
}

#[test]
fn v41_config_effort_tiers_validation() {
    let parsed = sample_v41_config();

    let mut bad_ep_key = parsed.clone();
    bad_ep_key.endpoints[0]
        .effort_tiers
        .insert("ultra".into(), "gpt-5".into());
    assert!(matches!(
        bad_ep_key.validate(),
        Err(PoolError::InvalidConfig(_))
    ));

    let mut bad_ep_val = parsed.clone();
    bad_ep_val.endpoints[0]
        .effort_tiers
        .insert("medium".into(), "   ".into());
    assert!(matches!(
        bad_ep_val.validate(),
        Err(PoolError::InvalidConfig(_))
    ));

    let mut bad_cli_key = parsed.clone();
    bad_cli_key.cli_accounts[0]
        .effort_tiers
        .insert("invalid".into(), "claude".into());
    assert!(matches!(
        bad_cli_key.validate(),
        Err(PoolError::InvalidConfig(_))
    ));

    let mut bad_cli_val = parsed;
    bad_cli_val.cli_accounts[0]
        .effort_tiers
        .insert("low".into(), "".into());
    assert!(matches!(
        bad_cli_val.validate(),
        Err(PoolError::InvalidConfig(_))
    ));
}

#[test]
fn failure_domain_and_network_policy_defaults_and_validation() {
    let ep_implicit = EndpointConfig {
        id: "ep1".into(),
        family: "openai".into(),
        base_url: "https://API.Example.com/v1".into(),
        model: "gpt-5".into(),
        ..EndpointConfig::default()
    };
    assert_eq!(
        ep_implicit.effective_failure_domain_id(),
        "https://api.example.com:443"
    );

    let ep_explicit = EndpointConfig {
        failure_domain_id: Some("  Shared-Proxy-A ".into()),
        ..ep_implicit.clone()
    };
    assert_eq!(ep_explicit.effective_failure_domain_id(), "shared-proxy-a");

    let cfg = PoolConfig::default();
    assert!(cfg.policy.connect_prefer_ipv4);
    assert_eq!(cfg.policy.connect_timeout_ms, None);
    assert_eq!(cfg.policy.http_proxy_mode, "env");
    assert_eq!(
        cfg.policy.effective_no_proxy(),
        crate::http_connect_policy::DEFAULT_NO_PROXY
    );
    assert_eq!(
        cfg.policy.network_connect_policy().proxy_mode,
        crate::http_connect_policy::ProxyMode::Env
    );

    let mut bad_mode = cfg.clone();
    bad_mode.policy.http_proxy_mode = "socks5".into();
    assert!(matches!(
        bad_mode.validate(),
        Err(PoolError::InvalidConfig(_))
    ));

    let mut bad_timeout = cfg;
    bad_timeout.policy.connect_timeout_ms = Some(10);
    assert!(matches!(
        bad_timeout.validate(),
        Err(PoolError::InvalidConfig(_))
    ));
}
