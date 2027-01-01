//! Cost-capped multi-slot scheduler, writer policy engine, batch applier, endpoint admin, and Mission orchestrator for `axon-pool`.

pub mod apply_batch;
pub mod compute;
pub mod endpoint_admin;
pub mod mission;
pub mod mission_audit;
pub mod mission_exec;
pub mod scheduler;
mod scheduler_writer;
pub mod scheduler_writer_policy;
pub mod synoe_admission;
pub mod synoe_quota_domain;

pub use apply_batch::{
    BatchAppliedItem, BatchApplyItemInput, BatchApplyReport, BatchRejectedItem,
    apply_candidate_batch,
};
pub use mission::{
    ApprovalChoice, MAX_ESCALATION_STEPS, MAX_MISSION_EVENTS, MAX_MISSION_RECORDS,
    MAX_REPLAN_ROUNDS, MAX_SAME_SLOT_AUDIT_FIX, MAX_TRANSIENT_RETRIES, MissionAction, MissionEvent,
    MissionManager, MissionPhase, MissionRecord, MissionWatchResponse, NeedsActionPayload,
    SteerMode, TaskTraceEntry, VerificationLevel, WatchState,
};
pub use mission_audit::{
    AuditNextStep, AuditVerdict, MAX_AUDIT_ROUNDS, audit_exclude_families,
    build_review_audit_prompt, decide_audit_next_step, parse_audit_verdict,
    prefer_heterogeneous_family, should_run_review_audit,
};
pub use mission_exec::{
    MissionRunInput, MissionRuntime, cancel_mission, pause_mission, resume_mission, rework_mission,
    start_mission, steer_mission, undo_mission,
};
pub use scheduler::{
    AdmissionCheck, BestOfNAttemptSummary, BestOfNCandidateOutcome, BestOfNPlan, BestOfNResult,
    CliSlotStatus, DispatchBudgetSpec, DispatchLiveCallback, DispatchLiveEvent, DispatchReceipt,
    DispatchRequest, DomainHealthProbeResult, DomainHealthState, EndpointSlotStatus,
    FAILURE_DOMAIN_COOLDOWN_MS, FAILURE_DOMAIN_HEALTH_UNHEALTHY_COOLDOWN_MS,
    FAILURE_DOMAIN_MAX_COOLDOWN_MS, FAILURE_DOMAIN_TRIP_THRESHOLD, FailureDomainTracker,
    PoolScheduler, PoolSchedulingMode, PoolStatusReport, ReadonlyPermit, WriterDispatchRequest,
    WriterPermits, is_domain_protocol_failure_error, is_model_allowed_on_endpoint,
    is_pinned_to_endpoint, parse_lan_health_body, resolve_endpoint_model, wall_now_ms,
};
pub use scheduler_writer::bon::{
    BonPairRecord, HARD_MAX_WRITER_BEST_OF_N, WriterBestOfNAttempt, WriterBestOfNPlan,
    WriterBestOfNResult, WriterBonStrategy,
};
pub use synoe_admission::{
    AdmissionAction, EndpointCandidate, LockedModelBlockedInfo, MitonDispatchOutcome,
    MitonDispatchRequest, ModelSelectionPolicy, SynoeMitonController, SynoeMitonError,
};
pub use synoe_quota_domain::{
    AcquiredSlot, DEFAULT_429_BASE_BACKOFF_MS, DEFAULT_429_MAX_BACKOFF_MS, DEFAULT_502_OPEN_MS,
    DEFAULT_502_THRESHOLD, DEFAULT_502_WINDOW_MS, DEFAULT_GLOBAL_BACKGROUND_CONCURRENCY,
    DEFAULT_MAX_PENDING_QUEUE, DEFAULT_PER_DOMAIN_CONCURRENCY, DomainCooldownSnapshot,
    DomainRejection, EndpointCircuitSnapshot, EndpointCircuitState, PendingRequest,
    QuotaDomainConfig, QuotaDomainController, RequestPriority,
};
