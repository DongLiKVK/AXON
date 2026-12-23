//! Offline routing strategy comparison engine (`SingleModel` vs `LowCostEscalate`).

pub mod engine;
pub mod fixture;
pub mod online;
pub mod types;

pub use engine::{DispatchGuard, compare_strategies, evaluate_strategy};
pub use fixture::{builtin_default_policy, builtin_offline_trace};
pub use online::{
    FailureClass, OnlineBudgetContext, OnlineCostTier, OnlineRoutingDecision, OnlineRoutingPolicy,
    OnlineSlotCandidate, RankedSlotDecision, SkippedSlotDecision, SlotHealthSnapshot,
    SlotObservationSample, SlotProfile, SlotRoutingAction, TASK_PROFILE_READONLY,
    TASK_PROFILE_WRITER_JS, TASK_PROFILE_WRITER_OTHER, TASK_PROFILE_WRITER_RUST,
    VerificationOutcome, apply_output_limit_gate, build_slot_profile, build_slot_profile_for_task,
    build_slot_profile_from_split, infer_writer_task_profile_key, normalize_task_profile_key,
    rank_online_slots, rank_online_slots_with_output_limit,
};
pub use types::{
    AttemptTrace, ComparisonReport, OfflineModelTrace, OfflineTraceDataset, RouterError,
    RouterPolicy, RoutingStrategy, StrategySummary, TaskOutcome, TaskResult,
};
