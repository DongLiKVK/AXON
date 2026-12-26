use axon_router::{
    BillingKind, CLI_AIMD_RECOVERY_MIN_PCT, CLI_LOW_WATERMARK_PCT, CooldownReason, EffortLevel,
    OnlineCostTier, PoolTier, PrivacyMode, RunMode, TaskRisk, V41RoutingRequest, V41SlotCandidate,
    compute_aimd_concurrency_cap, is_latency_spike, select_v41_slots, update_ewma_ms,
    v41_priority_group,
};

fn make_slot(
    slot_id: &str,
    model: &str,
    effort: EffortLevel,
    pool_tier: PoolTier,
    billing: BillingKind,
) -> V41SlotCandidate {
    V41SlotCandidate {
        slot_id: slot_id.to_string(),
        family: "openai".to_string(),
        model: model.to_string(),
        effort,
        pool_tier,
        billing,
        base_rank: 100,
        active_in_flight: 0,
        is_relay: false,
        eligible_now: true,
        in_cooldown: false,
        cooldown_reason: CooldownReason::None,
        capabilities: vec!["code".to_string(), "tools".to_string()],
        tail_samples: 0,
        latency_p95_ms: None,
        timeout_rate_bps: 0,
    }
}

#[test]
fn standard_risk_follows_exact_non_inverted_priority_order() {
    let candidates = vec![
        make_slot(
            "apex-payg",
            "gpt-5-pro",
            EffortLevel::High,
            PoolTier::Apex,
            BillingKind::Payg,
        ),
        make_slot(
            "apex-pkg",
            "gpt-5-pro",
            EffortLevel::Medium,
            PoolTier::Apex,
            BillingKind::PackageCredits,
        ),
        make_slot(
            "apex-free",
            "gpt-5-pro",
            EffortLevel::Low,
            PoolTier::Apex,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "reason-payg",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::Payg,
        ),
        make_slot(
            "work-payg",
            "gpt-4.1-mini",
            EffortLevel::Low,
            PoolTier::Workhorse,
            BillingKind::Payg,
        ),
        make_slot(
            "reason-pkg",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::PackageCredits,
        ),
        make_slot(
            "reason-free",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "work-pkg",
            "gpt-4.1-mini",
            EffortLevel::Medium,
            PoolTier::Workhorse,
            BillingKind::PackageCredits,
        ),
        make_slot(
            "work-free",
            "gpt-4.1-mini",
            EffortLevel::Medium,
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
        ),
    ];

    let req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        ..Default::default()
    };

    let decision = select_v41_slots(&candidates, &req);
    let ids: Vec<&str> = decision.ranked.iter().map(|s| s.slot_id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            "work-free",
            "work-pkg",
            "reason-free",
            "reason-pkg",
            "work-payg",
            "reason-payg",
            "apex-free",
            "apex-pkg",
            "apex-payg",
        ]
    );

    let groups: Vec<u8> = decision.ranked.iter().map(|s| s.priority_group).collect();
    assert_eq!(groups, vec![0, 1, 2, 3, 4, 4, 5, 6, 7]);

    // Free/package workhorse and reasoning are ungated; payg and apex are gated in Auto mode.
    assert!(!decision.approval_gate_required);
    assert!(decision.approval_reason.is_none());
    for slot in &decision.ranked[..4] {
        assert!(
            !slot.requires_approval_gate,
            "unexpected gate on {}",
            slot.slot_id
        );
    }
    for slot in &decision.ranked[4..] {
        assert!(
            slot.requires_approval_gate,
            "expected gate on {}",
            slot.slot_id
        );
    }
}

#[test]
fn high_risk_and_planner_reject_workhorse_and_prefer_reasoning_before_apex() {
    let candidates = vec![
        make_slot(
            "work-free",
            "gpt-4.1-mini",
            EffortLevel::Low,
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "apex-free",
            "claude-opus",
            EffortLevel::Medium,
            PoolTier::Apex,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "reason-payg",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::Payg,
        ),
        make_slot(
            "reason-pkg",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::PackageCredits,
        ),
        make_slot(
            "reason-free",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "apex-payg",
            "claude-opus",
            EffortLevel::High,
            PoolTier::Apex,
            BillingKind::Payg,
        ),
        make_slot(
            "apex-pkg",
            "claude-opus",
            EffortLevel::Medium,
            PoolTier::Apex,
            BillingKind::PackageCredits,
        ),
    ];

    for risk in [TaskRisk::HighRisk, TaskRisk::Planner] {
        assert_eq!(risk.min_pool_tier(), PoolTier::Reasoning);
        assert_eq!(
            v41_priority_group(risk, PoolTier::Workhorse, BillingKind::FreeCredits),
            None
        );

        let req = V41RoutingRequest {
            task_risk: risk,
            run_mode: RunMode::Auto,
            ..Default::default()
        };
        let decision = select_v41_slots(&candidates, &req);
        let ids: Vec<&str> = decision.ranked.iter().map(|s| s.slot_id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "reason-free",
                "reason-pkg",
                "reason-payg",
                "apex-free",
                "apex-pkg",
                "apex-payg",
            ]
        );
        assert_eq!(decision.skipped.len(), 1);
        assert_eq!(decision.skipped[0].slot_id, "work-free");
        assert!(decision.skipped[0].reason.contains("below_min_pool_tier"));
    }
}

#[test]
fn run_modes_enforce_economy_block_auto_gate_and_max_ungated() {
    let candidates = vec![
        make_slot(
            "reason-payg",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::Payg,
        ),
        make_slot(
            "apex-free",
            "claude-opus",
            EffortLevel::Medium,
            PoolTier::Apex,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "apex-payg",
            "claude-opus",
            EffortLevel::High,
            PoolTier::Apex,
            BillingKind::Payg,
        ),
    ];

    // Economy blocks both PAYG and Apex.
    let econ = select_v41_slots(
        &candidates,
        &V41RoutingRequest {
            run_mode: RunMode::Economy,
            ..Default::default()
        },
    );
    assert!(econ.ranked.is_empty());
    assert!(econ.selected().is_none());
    assert_eq!(econ.skipped.len(), 3);
    assert!(!econ.approval_gate_required);

    // Auto gates first touch of PAYG when unauthorized.
    let auto_payg = select_v41_slots(
        &candidates,
        &V41RoutingRequest {
            run_mode: RunMode::Auto,
            payg_authorized: false,
            apex_authorized: false,
            ..Default::default()
        },
    );
    assert_eq!(auto_payg.selected().unwrap().slot_id, "reason-payg");
    assert!(auto_payg.approval_gate_required);
    assert!(
        auto_payg
            .approval_reason
            .as_deref()
            .is_some_and(|r| r.contains("payg"))
    );

    // Auto ungates PAYG once authorized, while Apex remains gated if unauthorized.
    let auto_payg_auth = select_v41_slots(
        &candidates,
        &V41RoutingRequest {
            run_mode: RunMode::Auto,
            payg_authorized: true,
            apex_authorized: false,
            ..Default::default()
        },
    );
    assert!(!auto_payg_auth.approval_gate_required);
    assert!(!auto_payg_auth.ranked[0].requires_approval_gate);
    assert!(auto_payg_auth.ranked[1].requires_approval_gate);

    // Auto gates Apex when Apex is the top candidate and unauthorized.
    let apex_only = vec![candidates[1].clone()];
    let auto_apex = select_v41_slots(
        &apex_only,
        &V41RoutingRequest {
            run_mode: RunMode::Auto,
            apex_authorized: false,
            ..Default::default()
        },
    );
    assert!(auto_apex.approval_gate_required);
    assert!(
        auto_apex
            .approval_reason
            .as_deref()
            .is_some_and(|r| r.contains("apex"))
    );

    // Max authorizes PAYG and Apex without approval gate.
    let max_dec = select_v41_slots(
        &candidates,
        &V41RoutingRequest {
            run_mode: RunMode::Max,
            payg_authorized: false,
            apex_authorized: false,
            ..Default::default()
        },
    );
    assert!(!max_dec.approval_gate_required);
    assert!(max_dec.approval_reason.is_none());
    assert!(max_dec.ranked.iter().all(|s| !s.requires_approval_gate));
}

#[test]
fn effort_prefers_low_before_high_within_same_priority_group() {
    let candidates = vec![
        make_slot(
            "slot-max",
            "o3",
            EffortLevel::Max,
            PoolTier::Reasoning,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "slot-high",
            "o3",
            EffortLevel::High,
            PoolTier::Reasoning,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "slot-med",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "slot-low",
            "o3",
            EffortLevel::Low,
            PoolTier::Reasoning,
            BillingKind::FreeCredits,
        ),
    ];

    let decision = select_v41_slots(&candidates, &V41RoutingRequest::default());
    let efforts: Vec<EffortLevel> = decision.ranked.iter().map(|s| s.effort).collect();
    assert_eq!(
        efforts,
        vec![
            EffortLevel::Low,
            EffortLevel::Medium,
            EffortLevel::High,
            EffortLevel::Max,
        ]
    );
}

#[test]
fn privacy_official_only_skips_relay_endpoints() {
    let mut relay = make_slot(
        "relay-free",
        "gpt-4.1-mini",
        EffortLevel::Low,
        PoolTier::Workhorse,
        BillingKind::FreeCredits,
    );
    relay.is_relay = true;

    let official = make_slot(
        "official-pkg",
        "gpt-4.1-mini",
        EffortLevel::Medium,
        PoolTier::Workhorse,
        BillingKind::PackageCredits,
    );

    let decision = select_v41_slots(
        &[relay, official],
        &V41RoutingRequest {
            privacy_mode: PrivacyMode::OfficialOnlyNoRelay,
            ..Default::default()
        },
    );

    assert_eq!(decision.ranked.len(), 1);
    assert_eq!(decision.selected().unwrap().slot_id, "official-pkg");
    assert_eq!(decision.skipped.len(), 1);
    assert_eq!(decision.skipped[0].slot_id, "relay-free");
    assert_eq!(decision.skipped[0].reason, "privacy_official_only_no_relay");
}

#[test]
fn preferred_models_orders_by_model_at_effort_model_and_slot_id() {
    let candidates = vec![
        make_slot(
            "slot-a",
            "model-x",
            EffortLevel::Low,
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "slot-b",
            "model-y",
            EffortLevel::High,
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "slot-c",
            "model-z",
            EffortLevel::Medium,
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "slot-d",
            "model-w",
            EffortLevel::Low,
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
        ),
    ];

    let req = V41RoutingRequest {
        preferred_models: vec![
            "MODEL-Y@HIGH".to_string(),
            "model-z".to_string(),
            "SLOT-D".to_string(),
        ],
        ..Default::default()
    };

    let decision = select_v41_slots(&candidates, &req);
    let ids: Vec<&str> = decision.ranked.iter().map(|s| s.slot_id.as_str()).collect();
    assert_eq!(ids, vec!["slot-b", "slot-c", "slot-d", "slot-a"]);
}

#[test]
fn aimd_soft_landing_and_additive_recovery_with_ewma_spike() {
    // Low watermark (<= 15%) soft-lands to 1.
    assert_eq!(
        compute_aimd_concurrency_cap(Some(4), 6, Some(CLI_LOW_WATERMARK_PCT), false, true),
        1
    );
    assert_eq!(
        compute_aimd_concurrency_cap(Some(4), 6, Some(10), false, false),
        1
    );

    // Rate-limit or latency spike soft-lands to 1.
    let ewma = update_ewma_ms(None, 1_000);
    assert_eq!(ewma, 1_000);
    let ewma2 = update_ewma_ms(Some(ewma), 1_400);
    assert_eq!(ewma2, 1_100);
    assert!(!is_latency_spike(3_300, Some(ewma2)));
    assert!(is_latency_spike(3_301, Some(ewma2)));
    assert!(!is_latency_spike(5_000, None));
    assert!(!is_latency_spike(5_000, Some(0)));

    assert_eq!(
        compute_aimd_concurrency_cap(
            Some(5),
            6,
            Some(80),
            is_latency_spike(3_301, Some(ewma2)),
            false
        ),
        1
    );

    // Between 16% and 25%: preserve cap (no additive recovery).
    assert_eq!(
        compute_aimd_concurrency_cap(Some(2), 6, Some(CLI_AIMD_RECOVERY_MIN_PCT), false, true),
        2
    );

    // Above 25% or unknown remaining_pct with healthy success: additive +1 up to max_concurrency.
    assert_eq!(
        compute_aimd_concurrency_cap(Some(1), 4, Some(26), false, true),
        2
    );
    assert_eq!(
        compute_aimd_concurrency_cap(Some(2), 4, None, false, true),
        3
    );
    assert_eq!(
        compute_aimd_concurrency_cap(Some(4), 4, Some(90), false, true),
        4
    );

    // Without healthy success, preserve clamped cap.
    assert_eq!(
        compute_aimd_concurrency_cap(Some(2), 4, Some(90), false, false),
        2
    );
}

#[test]
fn snapshot_sha256_is_deterministic_and_sensitive_to_routing_inputs() {
    let candidates = vec![
        make_slot(
            "slot-1",
            "gpt-4.1-mini",
            EffortLevel::Low,
            PoolTier::Workhorse,
            BillingKind::FreeCredits,
        ),
        make_slot(
            "slot-2",
            "o3",
            EffortLevel::Medium,
            PoolTier::Reasoning,
            BillingKind::PackageCredits,
        ),
    ];
    let req = V41RoutingRequest::default();

    let d1 = select_v41_slots(&candidates, &req);
    let d2 = select_v41_slots(&candidates, &req);
    assert_eq!(d1.snapshot_sha256.len(), 64);
    assert_eq!(d1.snapshot_sha256, d2.snapshot_sha256);

    let d_max = select_v41_slots(
        &candidates,
        &V41RoutingRequest {
            run_mode: RunMode::Max,
            ..Default::default()
        },
    );
    assert_ne!(d1.snapshot_sha256, d_max.snapshot_sha256);
}

#[test]
fn enum_parsing_and_legacy_cost_tier_conversions() {
    assert_eq!(EffortLevel::parse("xhigh"), Some(EffortLevel::Max));
    assert_eq!(EffortLevel::parse("extra"), Some(EffortLevel::Max));
    assert_eq!(EffortLevel::parse("extra_high"), Some(EffortLevel::Max));
    assert_eq!(RunMode::parse("balanced"), Some(RunMode::Auto));
    assert_eq!(
        PrivacyMode::parse("official_only"),
        Some(PrivacyMode::OfficialOnlyNoRelay)
    );
    assert_eq!(
        CooldownReason::parse("account_risk_24h"),
        Some(CooldownReason::RiskControl24h)
    );

    assert_eq!(
        PoolTier::from_online_cost_tier(OnlineCostTier::FreePool),
        PoolTier::Workhorse
    );
    assert_eq!(
        PoolTier::from_online_cost_tier(OnlineCostTier::PaidMid),
        PoolTier::Reasoning
    );
    assert_eq!(
        PoolTier::from_online_cost_tier(OnlineCostTier::PaidHigh),
        PoolTier::Apex
    );
    assert_eq!(
        PoolTier::Reasoning.to_legacy_cost_tier(BillingKind::FreeCredits),
        OnlineCostTier::FreePool
    );
    assert_eq!(
        PoolTier::Reasoning.to_legacy_cost_tier(BillingKind::PackageCredits),
        OnlineCostTier::PaidMid
    );
    assert_eq!(
        BillingKind::from_online_cost_tier(OnlineCostTier::FreePool),
        BillingKind::FreeCredits
    );
    assert!(BillingKind::FreeCredits.is_quota_track());
    assert!(BillingKind::PackageCredits.is_quota_track());
    assert!(BillingKind::Payg.is_metered_payg());
}
