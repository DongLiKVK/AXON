//! Fast millisecond integration tests for `axon_pool::scheduler_writer_policy`.
//!
//! Exercises every strongly-typed policy enum transition and pure helper without
//! I/O, network calls, SQLite access, or wall-clock reads.

use axon_core::ExecutionStatus;
use axon_pool::scheduler_writer_policy::{
    BreakerAction, CliProbeAction, CooldownAction, FailoverDirective, KernelSettlementAction,
    NegativeResultAction, WriterCandidateSortKey, build_attempt_id, build_http_writer_config,
    compute_slot_cooldown_ms, decide_cli_driver_error, decide_cli_empty_receipt,
    decide_cli_error_result, decide_http_writer_failure, extract_cost_visibility,
    extract_verify_failure_signature, format_route_summary, is_cli_family_allowed,
    is_http_capability_failure, rank_writer_candidate_indices,
};
use axon_pool::{CostTier, DispatchFailureClass, PoolError};
use axon_provider::{CostVisibility, UsageReport};
use axon_security::l0_redact::OutboundSecretPolicy;

const AUTH_COOLDOWN_MS: u64 = 300_000;
const BASE_COOLDOWN_MS: u64 = 15_000;
const RATE_LIMIT_BASE_COOLDOWN_MS: u64 = 20_000;
const MAX_COOLDOWN_MS: u64 = 300_000;

#[test]
fn cli_family_allowed_rules() {
    assert!(is_cli_family_allowed(None));
    assert!(is_cli_family_allowed(Some("gemini")));
    assert!(is_cli_family_allowed(Some("GEMINI")));
    assert!(is_cli_family_allowed(Some("GeMiNi")));
    assert!(!is_cli_family_allowed(Some("openai")));
    assert!(!is_cli_family_allowed(Some("anthropic")));
    assert!(!is_cli_family_allowed(Some("gemini-2.5")));
    assert!(!is_cli_family_allowed(Some("")));
}

#[test]
fn build_attempt_id_index_zero_vs_subsequent() {
    assert_eq!(build_attempt_id("req-42", 0, "ep-primary"), "req-42");
    assert_eq!(
        build_attempt_id("req-42", 1, "ep-fallback"),
        "req-42-ep-fallback"
    );
    assert_eq!(
        build_attempt_id("req-42", 2, "cli-acc-0"),
        "req-42-cli-acc-0"
    );
    assert_eq!(build_attempt_id("req-42", 7, "retry"), "req-42-retry");
}

#[test]
fn rank_writer_candidate_indices_orders_demotion_tier_load_and_is_stable() {
    let empty: Vec<WriterCandidateSortKey> = Vec::new();
    assert!(rank_writer_candidate_indices(&empty).is_empty());

    let keys = vec![
        // 0: demoted free pool (must sort after all non-demoted candidates)
        WriterCandidateSortKey {
            demoted: true,
            cost_tier: CostTier::FreePool,
            load_key: (false, 0),
        },
        // 1: non-demoted paid high
        WriterCandidateSortKey {
            demoted: false,
            cost_tier: CostTier::PaidHigh,
            load_key: (false, 0),
        },
        // 2: non-demoted paid low, higher load
        WriterCandidateSortKey {
            demoted: false,
            cost_tier: CostTier::PaidLow,
            load_key: (true, 0),
        },
        // 3: non-demoted free pool, load (false, 2)
        WriterCandidateSortKey {
            demoted: false,
            cost_tier: CostTier::FreePool,
            load_key: (false, 2),
        },
        // 4: non-demoted free pool, load (false, 0) - first equal
        WriterCandidateSortKey {
            demoted: false,
            cost_tier: CostTier::FreePool,
            load_key: (false, 0),
        },
        // 5: non-demoted paid mid
        WriterCandidateSortKey {
            demoted: false,
            cost_tier: CostTier::PaidMid,
            load_key: (false, 0),
        },
        // 6: non-demoted free pool, load (false, 0) - second equal (must stay after 4)
        WriterCandidateSortKey {
            demoted: false,
            cost_tier: CostTier::FreePool,
            load_key: (false, 0),
        },
        // 7: non-demoted paid low, lower load
        WriterCandidateSortKey {
            demoted: false,
            cost_tier: CostTier::PaidLow,
            load_key: (false, 3),
        },
        // 8: demoted paid low (must sort after demoted free pool)
        WriterCandidateSortKey {
            demoted: true,
            cost_tier: CostTier::PaidLow,
            load_key: (false, 0),
        },
    ];

    assert_eq!(
        rank_writer_candidate_indices(&keys),
        vec![4, 6, 3, 7, 2, 5, 1, 0, 8]
    );
}

#[test]
fn build_http_writer_config_defaults_floor_and_overrides() {
    // Defaults: policy_max_turns used, ep_timeout_ms clamped up to min_http_timeout_ms.
    let floored = build_http_writer_config(
        None,
        12,
        None,
        None,
        30_000,
        120_000,
        None,
        45_000,
        OutboundSecretPolicy::Block,
    );
    assert_eq!(floored.max_turns, 12);
    assert_eq!(floored.max_tokens_per_turn, None);
    assert_eq!(floored.total_timeout_ms, 120_000);
    assert_eq!(floored.verify_command, None);
    assert_eq!(floored.verify_timeout_ms, 45_000);
    assert_eq!(floored.outbound_secret_policy, OutboundSecretPolicy::Block);

    // Endpoint timeout larger than min_http_timeout_ms is preserved when req_timeout_ms is None.
    let ep_larger = build_http_writer_config(
        None,
        8,
        Some(4096),
        None,
        180_000,
        120_000,
        Some("cargo test --lib".into()),
        60_000,
        OutboundSecretPolicy::Redact,
    );
    assert_eq!(ep_larger.max_turns, 8);
    assert_eq!(ep_larger.max_tokens_per_turn, Some(4096));
    assert_eq!(ep_larger.total_timeout_ms, 180_000);
    assert_eq!(
        ep_larger.verify_command.as_deref(),
        Some("cargo test --lib")
    );
    assert_eq!(ep_larger.verify_timeout_ms, 60_000);
    assert_eq!(
        ep_larger.outbound_secret_policy,
        OutboundSecretPolicy::Redact
    );

    // Explicit request overrides bypass policy_max_turns and min_http_timeout_ms floor.
    let overridden = build_http_writer_config(
        Some(5),
        12,
        Some(1024),
        Some(25_000),
        90_000,
        120_000,
        Some("cargo check".into()),
        15_000,
        OutboundSecretPolicy::Redact,
    );
    assert_eq!(overridden.max_turns, 5);
    assert_eq!(overridden.max_tokens_per_turn, Some(1024));
    assert_eq!(overridden.total_timeout_ms, 25_000);
    assert_eq!(overridden.verify_command.as_deref(), Some("cargo check"));
    assert_eq!(overridden.verify_timeout_ms, 15_000);
    assert_eq!(
        overridden.outbound_secret_policy,
        OutboundSecretPolicy::Redact
    );
}

#[test]
fn extract_cost_visibility_known_vs_unknown() {
    let known = UsageReport {
        cost: CostVisibility::Known {
            unit: "usd_micros".into(),
            amount: 1_250,
        },
        ..UsageReport::unknown("provider")
    };
    assert_eq!(
        extract_cost_visibility(&known),
        (true, Some("usd_micros"), Some(1_250))
    );

    let known_zero = UsageReport {
        cost: CostVisibility::Known {
            unit: "credits".into(),
            amount: 0,
        },
        ..UsageReport::unknown("provider")
    };
    assert_eq!(
        extract_cost_visibility(&known_zero),
        (true, Some("credits"), Some(0))
    );

    let unknown = UsageReport::unknown("not reported");
    assert_eq!(extract_cost_visibility(&unknown), (false, None, None));
}

#[test]
fn format_route_summary_empty_vs_non_empty_tag() {
    assert_eq!(format_route_summary("completed", ""), "completed");
    assert_eq!(
        format_route_summary("completed", "[route=explore]"),
        "completed [route=explore]"
    );
    assert_eq!(format_route_summary("", "tag"), " tag");
}

#[test]
fn extract_verify_failure_signature_multiline_and_fallbacks() {
    assert_eq!(
        extract_verify_failure_signature(
            "\n\n   \t \n  error[E0425]: cannot find value  \nsecond line",
            false
        ),
        "error[E0425]: cannot find value"
    );
    assert_eq!(
        extract_verify_failure_signature("   \n\t\r\n   ", true),
        "verify_timeout"
    );
    assert_eq!(
        extract_verify_failure_signature("   \n\t\r\n   ", false),
        "verify_failed"
    );
    assert_eq!(extract_verify_failure_signature("", true), "verify_timeout");
    assert_eq!(extract_verify_failure_signature("", false), "verify_failed");
}

#[test]
fn compute_slot_cooldown_ms_curves_caps_and_overflow_safety() {
    // Auth errors always receive AUTH_COOLDOWN_MS regardless of reason or prior failures.
    assert_eq!(
        compute_slot_cooldown_ms(true, "auth_error", 0),
        AUTH_COOLDOWN_MS
    );
    assert_eq!(
        compute_slot_cooldown_ms(true, "rate_limited_429", 5),
        AUTH_COOLDOWN_MS
    );
    assert_eq!(
        compute_slot_cooldown_ms(true, "missing_env", u32::MAX),
        AUTH_COOLDOWN_MS
    );

    // Rate-limit exponential curve: 20_000 * 2^min(prev, 4), capped at 300_000.
    assert_eq!(
        compute_slot_cooldown_ms(false, "rate_limited_429", 0),
        RATE_LIMIT_BASE_COOLDOWN_MS
    );
    assert_eq!(
        compute_slot_cooldown_ms(false, "rate_limited_429", 1),
        40_000
    );
    assert_eq!(
        compute_slot_cooldown_ms(false, "rate_limited_429", 2),
        80_000
    );
    assert_eq!(
        compute_slot_cooldown_ms(false, "rate_limited_429", 3),
        160_000
    );
    // 20_000 * 16 = 320_000 -> capped at MAX_COOLDOWN_MS (300_000).
    assert_eq!(
        compute_slot_cooldown_ms(false, "rate_limited_429", 4),
        MAX_COOLDOWN_MS
    );
    assert_eq!(
        compute_slot_cooldown_ms(false, "rate_limited_429", u32::MAX),
        MAX_COOLDOWN_MS
    );

    // Generic exponential curve: 15_000 * 2^min(prev, 5), capped at 300_000.
    assert_eq!(
        compute_slot_cooldown_ms(false, "http_error", 0),
        BASE_COOLDOWN_MS
    );
    assert_eq!(compute_slot_cooldown_ms(false, "http_error", 1), 30_000);
    assert_eq!(compute_slot_cooldown_ms(false, "http_error", 2), 60_000);
    assert_eq!(compute_slot_cooldown_ms(false, "http_error", 3), 120_000);
    assert_eq!(compute_slot_cooldown_ms(false, "http_error", 4), 240_000);
    // 15_000 * 32 = 480_000 -> capped at MAX_COOLDOWN_MS (300_000).
    assert_eq!(
        compute_slot_cooldown_ms(false, "network_error", 5),
        MAX_COOLDOWN_MS
    );
    assert_eq!(
        compute_slot_cooldown_ms(false, "timeout", u32::MAX),
        MAX_COOLDOWN_MS
    );
}

#[test]
fn is_http_capability_failure_classifies_all_six_reasons() {
    let capability_reasons = [
        "no_edits",
        "verify_failed",
        "max_turns_exceeded",
        "output_truncated",
        "l0_rejected",
        "invalid_response",
    ];
    for reason in capability_reasons {
        assert!(
            is_http_capability_failure(reason),
            "expected capability reason `{reason}`"
        );
    }

    let transient_reasons = [
        "rate_limited_429",
        "http_error",
        "network_error",
        "auth_error",
        "missing_env",
        "timeout",
        "killed",
        "provider_error",
        "empty_receipt",
        "",
    ];
    for reason in transient_reasons {
        assert!(
            !is_http_capability_failure(reason),
            "expected non-capability reason `{reason}`"
        );
    }
}

#[test]
fn decide_http_writer_failure_capability_with_and_without_logical_task() {
    for reason in ["verify_failed", "no_edits", "max_turns_exceeded"] {
        // With logical task and explicit failure signature.
        let with_sig = decide_http_writer_failure(
            reason,
            &PoolError::Worktree("writer capability failure".into()),
            false,
            true,
            Some("custom_sig"),
            2,
            "[r=1]",
        );
        assert_eq!(with_sig.status_label, "failed");
        assert_eq!(with_sig.err_code, "provider_error");
        assert_eq!(with_sig.failure_class, DispatchFailureClass::Capability);
        assert_eq!(with_sig.failure_reason, reason);
        assert_eq!(with_sig.breaker, BreakerAction::Skip);
        assert_eq!(with_sig.cooldown, CooldownAction::None);
        assert_eq!(
            with_sig.negative_result,
            NegativeResultAction::Record {
                failure_stage: reason,
                failure_class: "capability",
                signature: "custom_sig".into(),
            }
        );
        assert_eq!(
            with_sig.kernel,
            KernelSettlementAction::Finalize {
                status: ExecutionStatus::Failed,
                summary: "http writer error: provider_error [r=1]".into(),
            }
        );
        assert_eq!(with_sig.failover, FailoverDirective::ContinueNextCandidate);

        // With logical task and None signature -> falls back to reason.
        let fallback_sig = decide_http_writer_failure(
            reason,
            &PoolError::Worktree("writer capability failure".into()),
            true,
            true,
            None,
            0,
            "",
        );
        assert_eq!(
            fallback_sig.negative_result,
            NegativeResultAction::Record {
                failure_stage: reason,
                failure_class: "capability",
                signature: reason.into(),
            }
        );
        assert_eq!(fallback_sig.failover, FailoverDirective::StopAndReturnError);

        // Without logical task -> NegativeResultAction::Skip.
        let no_task = decide_http_writer_failure(
            reason,
            &PoolError::Worktree("writer capability failure".into()),
            false,
            false,
            Some("ignored_sig"),
            0,
            "",
        );
        assert_eq!(no_task.breaker, BreakerAction::Skip);
        assert_eq!(no_task.cooldown, CooldownAction::None);
        assert_eq!(no_task.negative_result, NegativeResultAction::Skip);
        assert_eq!(no_task.failover, FailoverDirective::ContinueNextCandidate);
    }
}

#[test]
fn decide_http_writer_failure_output_truncated_and_invalid_response() {
    let truncated = decide_http_writer_failure(
        "output_truncated",
        &PoolError::OutputTruncated {
            slot_id: "ep-1".into(),
        },
        false,
        true,
        Some("sig"),
        1,
        "[t]",
    );
    assert_eq!(truncated.status_label, "truncated");
    assert_eq!(truncated.err_code, "output_truncated");
    assert_eq!(truncated.failure_class, DispatchFailureClass::Capability);
    assert_eq!(truncated.failure_reason, "output_truncated");
    assert_eq!(truncated.breaker, BreakerAction::Skip);
    assert_eq!(truncated.cooldown, CooldownAction::None);
    assert_eq!(truncated.negative_result, NegativeResultAction::Skip);
    assert_eq!(
        truncated.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: "http writer error: output_truncated [t]".into(),
        }
    );
    assert_eq!(truncated.failover, FailoverDirective::ContinueNextCandidate);

    let invalid_resp = decide_http_writer_failure(
        "invalid_response",
        &PoolError::InvalidResponse("malformed json".into()),
        false,
        true,
        Some("sig"),
        1,
        "",
    );
    assert_eq!(invalid_resp.status_label, "failed");
    assert_eq!(invalid_resp.err_code, "invalid_response");
    assert_eq!(invalid_resp.failure_class, DispatchFailureClass::Capability);
    assert_eq!(invalid_resp.failure_reason, "invalid_response");
    assert_eq!(invalid_resp.breaker, BreakerAction::Skip);
    assert_eq!(invalid_resp.cooldown, CooldownAction::None);
    assert_eq!(invalid_resp.negative_result, NegativeResultAction::Skip);
    assert_eq!(
        invalid_resp.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: "http writer error: invalid_response".into(),
        }
    );
    assert_eq!(
        invalid_resp.failover,
        FailoverDirective::ContinueNextCandidate
    );
}

#[test]
fn decide_http_writer_failure_l0_rejected_and_rate_limited() {
    let l0 = decide_http_writer_failure(
        "l0_rejected",
        &PoolError::L0SecretBlocked {
            hit_count: 1,
            categories: vec!["openai_key".into()],
        },
        false,
        true,
        Some("secret"),
        0,
        "[l0]",
    );
    assert_eq!(l0.status_label, "blocked_l0");
    assert_eq!(l0.err_code, "l0_secret_blocked");
    assert_eq!(l0.failure_class, DispatchFailureClass::Capability);
    assert_eq!(l0.failure_reason, "l0_rejected");
    assert_eq!(l0.breaker, BreakerAction::Skip);
    assert_eq!(l0.cooldown, CooldownAction::None);
    assert_eq!(l0.negative_result, NegativeResultAction::Skip);
    assert_eq!(
        l0.kernel,
        KernelSettlementAction::ReleaseUnbilled {
            summary: "http writer unbilled rejection: l0_rejected [l0]".into(),
        }
    );
    assert_eq!(l0.failover, FailoverDirective::StopAndReturnError);

    let rl = decide_http_writer_failure(
        "http_error",
        &PoolError::Http {
            status: Some(429),
            message: "rate limited".into(),
        },
        false,
        true,
        None,
        2,
        "[rl]",
    );
    assert_eq!(rl.status_label, "failed");
    assert_eq!(rl.err_code, "http_429");
    assert_eq!(rl.failure_class, DispatchFailureClass::Transient);
    assert_eq!(rl.failure_reason, "rate_limited_429");
    assert_eq!(
        rl.breaker,
        BreakerAction::RecordFailure {
            counts_toward_trip: true
        }
    );
    assert_eq!(
        rl.cooldown,
        CooldownAction::ApplyCooldown {
            cooldown_ms: 80_000
        }
    );
    assert_eq!(rl.negative_result, NegativeResultAction::Skip);
    assert_eq!(
        rl.kernel,
        KernelSettlementAction::ReleaseUnbilled {
            summary: "http writer unbilled rejection: rate_limited_429 [rl]".into(),
        }
    );
    assert_eq!(rl.failover, FailoverDirective::ContinueNextCandidate);
}

#[test]
fn decide_http_writer_failure_cancelled_timeout_invalid_request_and_auth() {
    // PoolError::Cancelled -> breaker does not count toward trip, no cooldown, Cancelled status, stops failover.
    let cancelled =
        decide_http_writer_failure("killed", &PoolError::Cancelled, false, true, None, 3, "[c]");
    assert_eq!(cancelled.status_label, "cancelled");
    assert_eq!(cancelled.err_code, "cancelled");
    assert_eq!(cancelled.failure_class, DispatchFailureClass::Transient);
    assert_eq!(cancelled.failure_reason, "killed");
    assert_eq!(
        cancelled.breaker,
        BreakerAction::RecordFailure {
            counts_toward_trip: false
        }
    );
    assert_eq!(cancelled.cooldown, CooldownAction::None);
    assert_eq!(cancelled.negative_result, NegativeResultAction::Skip);
    assert_eq!(
        cancelled.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Cancelled,
            summary: "http writer error: cancelled [c]".into(),
        }
    );
    assert_eq!(cancelled.failover, FailoverDirective::StopAndReturnError);

    // PoolError::Timeout without worktree mutation -> TimedOut, cooldown applied, ContinueNextCandidate.
    let timeout_clean =
        decide_http_writer_failure("timeout", &PoolError::Timeout, false, false, None, 1, "");
    assert_eq!(timeout_clean.status_label, "timeout");
    assert_eq!(timeout_clean.err_code, "timeout");
    assert_eq!(timeout_clean.failure_class, DispatchFailureClass::Transient);
    assert_eq!(timeout_clean.failure_reason, "timeout");
    assert_eq!(
        timeout_clean.breaker,
        BreakerAction::RecordFailure {
            counts_toward_trip: true
        }
    );
    assert_eq!(
        timeout_clean.cooldown,
        CooldownAction::ApplyCooldown {
            cooldown_ms: 45_000
        }
    );
    assert_eq!(
        timeout_clean.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::TimedOut,
            summary: "http writer error: timeout".into(),
        }
    );
    assert_eq!(
        timeout_clean.failover,
        FailoverDirective::ContinueNextCandidate
    );

    // PoolError::Timeout with worktree mutation -> StopAndReturnError.
    let timeout_mutated =
        decide_http_writer_failure("timeout", &PoolError::Timeout, true, false, None, 1, "");
    assert_eq!(
        timeout_mutated.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::TimedOut,
            summary: "http writer error: timeout".into(),
        }
    );
    assert_eq!(
        timeout_mutated.failover,
        FailoverDirective::StopAndReturnError
    );

    // PoolError::InvalidRequest -> unbilled release + StopAndReturnError.
    let invalid_req = decide_http_writer_failure(
        "invalid_request",
        &PoolError::InvalidRequest("empty owned_files".into()),
        false,
        false,
        None,
        0,
        "[inv]",
    );
    assert_eq!(invalid_req.failure_class, DispatchFailureClass::Transient);
    assert_eq!(
        invalid_req.kernel,
        KernelSettlementAction::ReleaseUnbilled {
            summary: "http writer unbilled rejection: provider_error [inv]".into(),
        }
    );
    assert_eq!(invalid_req.failover, FailoverDirective::StopAndReturnError);

    // Auth error (HTTP 401) -> AUTH_COOLDOWN_MS applied, ContinueNextCandidate.
    let auth = decide_http_writer_failure(
        "http_error",
        &PoolError::Http {
            status: Some(401),
            message: "unauthorized".into(),
        },
        false,
        false,
        None,
        0,
        "",
    );
    assert_eq!(auth.err_code, "http_401");
    assert_eq!(auth.failure_reason, "auth_error");
    assert_eq!(
        auth.cooldown,
        CooldownAction::ApplyCooldown {
            cooldown_ms: AUTH_COOLDOWN_MS
        }
    );
    assert_eq!(auth.failover, FailoverDirective::ContinueNextCandidate);
}

#[test]
fn decide_cli_empty_receipt_submitted_false_vs_true() {
    let not_submitted = decide_cli_empty_receipt(false, "");
    assert_eq!(not_submitted.status_label, "empty_output");
    assert_eq!(not_submitted.err_code, "empty_receipt");
    assert_eq!(
        not_submitted.failure_class,
        DispatchFailureClass::Capability
    );
    assert_eq!(not_submitted.failure_reason, "empty_receipt");
    assert!(!not_submitted.counts_as_quota_or_human);
    assert!(not_submitted.empty_output);
    assert_eq!(not_submitted.probe, CliProbeAction::None);
    assert_eq!(
        not_submitted.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: "empty receipt from cli writer slot".into(),
        }
    );
    assert_eq!(
        not_submitted.failover,
        FailoverDirective::ContinueNextCandidate
    );

    let submitted = decide_cli_empty_receipt(true, "[r=cli]");
    assert!(submitted.empty_output);
    assert!(!submitted.counts_as_quota_or_human);
    assert_eq!(submitted.probe, CliProbeAction::None);
    assert_eq!(
        submitted.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: "empty receipt from cli writer slot [r=cli]".into(),
        }
    );
    assert_eq!(submitted.failover, FailoverDirective::StopAndReturnError);
}

#[test]
fn decide_cli_error_result_human_quota_generic_and_submitted() {
    let blocked_human =
        decide_cli_error_result("BLOCKED_HUMAN", true, false, "transient_error", "[h]");
    assert_eq!(blocked_human.status_label, "failed");
    assert_eq!(blocked_human.err_code, "BLOCKED_HUMAN");
    assert_eq!(blocked_human.failure_class, DispatchFailureClass::Transient);
    assert_eq!(blocked_human.failure_reason, "transient_error");
    assert!(blocked_human.counts_as_quota_or_human);
    assert!(!blocked_human.empty_output);
    assert_eq!(blocked_human.probe, CliProbeAction::MarkBlockedHuman);
    assert_eq!(
        blocked_human.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: "cli writer error: BLOCKED_HUMAN [h]".into(),
        }
    );
    assert_eq!(
        blocked_human.failover,
        FailoverDirective::ContinueNextCandidate
    );

    for quota_code in ["QUOTA_RESERVE", "QUOTA_EMPTY"] {
        let quota = decide_cli_error_result(quota_code, false, false, "rate_limited_429", "");
        assert!(quota.counts_as_quota_or_human);
        assert_eq!(quota.probe, CliProbeAction::None);
        assert_eq!(quota.failure_reason, "rate_limited_429");
        assert_eq!(quota.failover, FailoverDirective::ContinueNextCandidate);
    }

    let generic = decide_cli_error_result("EXIT_1", false, false, "transient_error", "");
    assert!(!generic.counts_as_quota_or_human);
    assert_eq!(generic.probe, CliProbeAction::None);
    assert_eq!(generic.failover, FailoverDirective::ContinueNextCandidate);

    // submitted = true stops failover even for transient/quota errors.
    let submitted_stop =
        decide_cli_error_result("QUOTA_EMPTY", false, true, "rate_limited_429", "[s]");
    assert!(submitted_stop.counts_as_quota_or_human);
    assert_eq!(submitted_stop.probe, CliProbeAction::None);
    assert_eq!(
        submitted_stop.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: "cli writer error: QUOTA_EMPTY [s]".into(),
        }
    );
    assert_eq!(
        submitted_stop.failover,
        FailoverDirective::StopAndReturnError
    );
}

#[test]
fn decide_cli_driver_error_invalid_cancelled_timeout_and_transient() {
    let invalid = decide_cli_driver_error(&PoolError::InvalidRequest("secret hit".into()), "[tag]");
    assert_eq!(invalid.status_label, "failed");
    assert_eq!(invalid.err_code, "invalid_request");
    assert_eq!(invalid.failure_class, DispatchFailureClass::Capability);
    assert_eq!(invalid.failure_reason, "l0_rejected");
    assert!(!invalid.counts_as_quota_or_human);
    assert!(!invalid.empty_output);
    assert_eq!(invalid.probe, CliProbeAction::None);
    assert_eq!(
        invalid.kernel,
        KernelSettlementAction::ReleaseUnbilled {
            summary: "cli_invalid_request [tag]".into(),
        }
    );
    assert_eq!(invalid.failover, FailoverDirective::StopAndReturnError);

    let cancelled = decide_cli_driver_error(&PoolError::Cancelled, "[c]");
    assert_eq!(cancelled.status_label, "cancelled");
    assert_eq!(cancelled.err_code, "cancelled");
    assert_eq!(cancelled.failure_class, DispatchFailureClass::Transient);
    assert_eq!(cancelled.failure_reason, "killed");
    assert_eq!(cancelled.probe, CliProbeAction::None);
    assert_eq!(
        cancelled.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Cancelled,
            summary: "cli writer failed: cancelled [c]".into(),
        }
    );
    assert_eq!(cancelled.failover, FailoverDirective::StopAndReturnError);

    let timeout = decide_cli_driver_error(&PoolError::Timeout, "");
    assert_eq!(timeout.status_label, "timeout");
    assert_eq!(timeout.err_code, "timeout");
    assert_eq!(timeout.failure_class, DispatchFailureClass::Transient);
    assert_eq!(timeout.failure_reason, "timeout");
    assert_eq!(
        timeout.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::TimedOut,
            summary: "cli writer failed: timeout".into(),
        }
    );
    assert_eq!(timeout.failover, FailoverDirective::StopAndReturnError);

    let transient = decide_cli_driver_error(&PoolError::CliDriver("spawn failed".into()), "[d]");
    assert_eq!(transient.status_label, "failed");
    assert_eq!(transient.err_code, "provider_error");
    assert_eq!(transient.failure_class, DispatchFailureClass::Transient);
    assert_eq!(transient.failure_reason, "provider_error");
    assert!(!transient.counts_as_quota_or_human);
    assert!(!transient.empty_output);
    assert_eq!(transient.probe, CliProbeAction::None);
    assert_eq!(
        transient.kernel,
        KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary: "cli writer failed: provider_error [d]".into(),
        }
    );
    assert_eq!(transient.failover, FailoverDirective::ContinueNextCandidate);
}

#[test]
fn extract_verify_failure_signature_skips_cargo_compile_noise_for_error_code() {
    let output = "\
   Compiling cfg-if v1.0.5
   Checking axon-pool v0.1.0
   Blocking waiting for file lock on build directory
warning: in the working copy of 'src/lib.rs', LF will be replaced by CRLF
   error[E0425]: cannot find value `missing_var` in this scope
  --> src/lib.rs:42:5
";
    assert_eq!(
        extract_verify_failure_signature(output, false),
        "error[E0425]: cannot find value `missing_var` in this scope"
    );
}

#[test]
fn extract_verify_failure_signature_skips_test_runner_header_for_failed_test() {
    let output = "\
   Finished `test` profile [unoptimized + debuginfo] target(s) in 1.20s
   Running unittests src/lib.rs (target/debug/deps/axon_pool-1234)

running 20 tests
test alpha ... ok
test foo ... FAILED
test bar ... ok
";
    assert_eq!(
        extract_verify_failure_signature(output, false),
        "test foo ... FAILED"
    );
}

#[test]
fn extract_verify_failure_signature_picks_assertion_inside_noisy_output() {
    let output = "\
   Compiling axon-pool v0.1.0
--- stderr ---
note: running with RUST_BACKTRACE=1
  assertion left == right failed: expected 2 got 3
   ...[truncated]...
";
    assert_eq!(
        extract_verify_failure_signature(output, false),
        "assertion left == right failed: expected 2 got 3"
    );
}

#[test]
fn extract_verify_failure_signature_detects_python_and_node_diagnostics() {
    let py_assert = "\
Running pytest tests/test_math.py
collected 4 items
    AssertionError: expected 42, got 0
";
    assert_eq!(
        extract_verify_failure_signature(py_assert, false),
        "AssertionError: expected 42, got 0"
    );

    let py_syntax = "\
Running python -m unittest
  File \"app.py\", line 12
SyntaxError: invalid syntax
";
    assert_eq!(
        extract_verify_failure_signature(py_syntax, false),
        "SyntaxError: invalid syntax"
    );

    let node_type = "\
Running node --test
TAP version 13
TypeError: Cannot read properties of undefined (reading 'id')
";
    assert_eq!(
        extract_verify_failure_signature(node_type, false),
        "TypeError: Cannot read properties of undefined (reading 'id')"
    );

    let node_tap = "\
Running npm test
ok 1 - loads config
not ok 2 - rejects invalid payload
";
    assert_eq!(
        extract_verify_failure_signature(node_tap, false),
        "not ok 2 - rejects invalid payload"
    );
}

#[test]
fn extract_verify_failure_signature_falls_back_to_first_non_noise_line() {
    let output = "\
   Compiling serde v1.0.200
   Doc-tests axon_pool
--- stderr ---
...[truncated]...
   custom verifier exited with status 2
   secondary detail line
";
    assert_eq!(
        extract_verify_failure_signature(output, false),
        "custom verifier exited with status 2"
    );
}

#[test]
fn extract_verify_failure_signature_noise_only_and_blank_fallbacks() {
    let noise_only = "\
   Compiling cfg-if v1.0.5
   running 20 tests
   --- stderr ---
   ...[truncated]...
";
    assert_eq!(
        extract_verify_failure_signature(noise_only, false),
        "Compiling cfg-if v1.0.5"
    );
    assert_eq!(
        extract_verify_failure_signature("   \n\t  \r\n", true),
        "verify_timeout"
    );
    assert_eq!(
        extract_verify_failure_signature("   \n\t  \r\n", false),
        "verify_failed"
    );
}

#[test]
fn extract_verify_failure_signature_truncates_multibyte_utf8_at_200_chars() {
    let long_diag = format!("error: {}", "中".repeat(250));
    let output = format!("Compiling cfg-if v1.0.5\n  {long_diag}\n");
    let sig = extract_verify_failure_signature(&output, false);
    assert_eq!(sig.chars().count(), 200);
    assert!(sig.starts_with("error: 中中中"));
    assert_eq!(sig, format!("error: {}", "中".repeat(193)));
}
