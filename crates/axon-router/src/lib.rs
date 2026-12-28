//! Offline routing strategy comparison engine (`SingleModel` vs `LowCostEscalate`).

pub mod engine;
pub mod fixture;
pub mod online;
pub mod online_protocol_health;
mod online_snapshot;
pub mod types;
pub mod v41_pool;

pub use engine::{DispatchGuard, compare_strategies, evaluate_strategy};
pub use fixture::{builtin_default_policy, builtin_offline_trace};
pub use online::{
    FailureClass, OnlineBudgetContext, OnlineCostTier, OnlineRoutingDecision, OnlineRoutingPolicy,
    OnlineSlotCandidate, RankedSlotDecision, RoutingObjective, SkippedSlotDecision,
    SlotHealthSnapshot, SlotObservationSample, SlotProfile, SlotRoutingAction,
    TASK_PROFILE_READONLY, TASK_PROFILE_WRITER_JS, TASK_PROFILE_WRITER_OTHER,
    TASK_PROFILE_WRITER_RUST, VerificationOutcome, apply_output_limit_gate, build_slot_profile,
    build_slot_profile_for_task, build_slot_profile_from_split, infer_writer_task_profile_key,
    normalize_task_profile_key, rank_online_slots, rank_online_slots_with_output_limit,
};
pub use online_protocol_health::{
    PROTOCOL_AVAILABILITY_DEMOTE_BPS, PROTOCOL_AVAILABILITY_MIN_SAMPLES,
    PROTOCOL_TIMEOUT_UNHEALTHY_STREAK_THRESHOLD, PROTOCOL_UNHEALTHY_PENALTY,
    PROTOCOL_UNHEALTHY_STREAK_THRESHOLD, ProtocolHealthSummary, evaluate_protocol_health,
    is_protocol_failure_reason, is_protocol_failure_sample, protocol_health_penalty,
};
pub use types::{
    AttemptTrace, ComparisonReport, OfflineModelTrace, OfflineTraceDataset, RouterError,
    RouterPolicy, RoutingStrategy, StrategySummary, TaskOutcome, TaskResult,
};
pub use v41_pool::{
    BillingKind, CLI_AIMD_RECOVERY_MIN_PCT, CLI_LOW_WATERMARK_PCT, CooldownReason, EffortLevel,
    HARD_FAILURE_STREAK_THRESHOLD, PoolTier, PrivacyMode, QUOTA_EXHAUSTED_COOLDOWN_MS,
    RISK_CONTROL_24H_COOLDOWN_MS, RunMode, SHORT_HARD_FAILURE_COOLDOWN_MS, TaskRisk,
    V41_TAIL_MIN_SAMPLES, V41_TAIL_P95_THRESHOLD_MS, V41_TAIL_RECOVERY_PROBE_EVERY_N,
    V41_TAIL_TIMEOUT_RATE_BPS, V41RoutingDecision, V41RoutingRequest, V41SelectedSlot,
    V41SkippedSlot, V41SlotCandidate, compute_aimd_concurrency_cap, compute_v41_tail_penalty,
    is_latency_spike, select_v41_slots, update_ewma_ms, v41_priority_group,
};
