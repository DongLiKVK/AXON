//! Offline routing strategy comparison engine (`SingleModel` vs `LowCostEscalate`).

pub mod engine;
pub mod fixture;
pub mod types;

pub use engine::{DispatchGuard, compare_strategies, evaluate_strategy};
pub use fixture::{builtin_default_policy, builtin_offline_trace};
pub use types::{
    AttemptTrace, ComparisonReport, OfflineModelTrace, OfflineTraceDataset, RouterError,
    RouterPolicy, RoutingStrategy, StrategySummary, TaskOutcome, TaskResult,
};
