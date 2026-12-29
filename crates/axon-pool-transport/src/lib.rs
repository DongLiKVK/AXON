//! Protocol transport, configuration, secret store, host guard, CLI driver, and SQLite WAL ledger for `axon-pool`.

pub mod adaptive_admission;
pub mod burst_rotation;
pub mod cli_driver;
pub mod config;
pub mod context_pack;
pub mod host_guard;
pub mod http;
pub mod http_connect_policy;
pub mod ledger;
pub mod legacy_import;
pub mod policy_profile;
pub mod prefill_heartbeat;
pub mod retry_after;
pub mod secrets;
pub mod slot_profile;
pub mod synoe_egress;
pub mod write_receipt_reconcile;

pub use adaptive_admission::{
    AdaptiveAdmissionController, CoordinatorWaitGuard, PendingVerifyGuard, PoolConcurrencyMode,
};
pub use burst_rotation::{
    BURST_STICKY_MAX, BurstRotationTracker, resolve_burst_rotation_seed, rotate_equivalent_prefix,
};
pub use cli_driver::{
    AXON_PROGRESS_ENV, AXON_PROGRESS_PREFIX, CLI_CONSERVE_THRESHOLD, CLI_RESERVE_THRESHOLD,
    CliAccountProbe, CliBudgetState, CliDriver, CliDriverRunResult, CliProgressCallback,
    CliProgressEvent, is_blocked_human_error, parse_progress_line, resolve_dispatch_script,
    resolve_node_exe, validate_cli_model, validate_cli_prompt,
};
pub use config::{
    CliAccountConfig, CostTier, EndpointConfig, HARD_MAX_BEST_OF_N, PoolConfig, PoolPolicy,
    RoutingObjective, default_config_path, default_ledger_path, load_config, save_config,
};
pub use context_pack::{
    ContextPackFn, DEFAULT_CONTEXT_BUDGET_BYTES, DaemonHooks, OutputFoldFn,
    append_packed_context_to_prompt, clamp_context_budget_bytes, pack_context_symbols_fallback,
    resolve_packed_context,
};
pub use host_guard::{
    CpuTickSample, HostGuard, HostGuardPolicy, HostGuardStatus, HostPressureState,
    HostResourceSnapshot, ResourceProfile, compute_hardware_caps, probe_host_resources,
};
pub use http::{
    EndpointCallResult, ModelsListResult, ParsedUrl, ToolCall, ToolCallResult, ToolChatMessage,
    ToolFunctionCall, accumulate_usage, build_tls_config, fetch_openai_models, parse_endpoint_url,
    post_openai_chat, post_openai_chat_with_tools, post_openai_chat_with_tools_with_effort,
};
pub use http_connect_policy::{
    ConnectPolicy, DEFAULT_NO_PROXY, ProxyEndpoint, ProxyMode, ProxyRoute,
    connect_any_addr_with_policy, current_connect_policy, host_matches_no_proxy,
    order_addrs_by_preference, parse_proxy_url, resolve_proxy_route, resolve_proxy_route_from_env,
    set_default_connect_policy,
};
pub use ledger::{
    DispatchFailureClass, DispatchFinish, DispatchLogEntry, DispatchStart, LedgerSummary,
    LogicalTaskDeliveryCost, NewNegativeResult, PoolLedger, SlotHealth, SlotObservation,
    StageTimings, StoredDispatchVerification, StoredNegativeResult, TokenUsageBreakdown,
    VerificationOutcome,
};
pub use legacy_import::{ImportSummary, import_legacy_preferences};
pub use retry_after::{
    DEAD_MODEL_COOLDOWN_MS, MAX_RETRY_AFTER_MS, extract_retry_after_ms, is_dead_model_http_error,
    parse_retry_after_ms,
};
pub use secrets::{
    SECRET_STORE_SCHEMA_VERSION, SecretStore, secrets_path_for_config, secrets_path_for_state_dir,
};
pub use slot_profile::{
    DEFAULT_COMPACT_MAX_PROFILES, DEFAULT_PROFILE_MAX_ROWS, DEFAULT_PROFILE_WINDOW_MS,
    SlotCapabilityProfile, aggregate_slot_profiles, truncate_profiles_to_budget,
};
pub use synoe_egress::{
    AccountBillingClass, ControlledEgressGate, ControlledHttpError, ControlledHttpResponse,
    CredentialDomain, CredentialHandle, EgressEndpointSpec, EgressSendIntent, EgressSendLease,
    InFlightRecord, IsolatedCredentialDomain, StopCloseReceipt, SynoeEgressError,
    ZeroByteReconnectEvent, send_controlled_http_once,
    send_controlled_http_with_zero_byte_reconnect,
};
pub use write_receipt_reconcile::{
    WriteReceiptReconciliation, WriteReceiptVerdict, is_receipt_loss_error,
    reconcile_lost_write_receipt,
};

use thiserror::Error;

/// Errors returned by `axon-pool`.
///
/// Error strings never include API key values, authorization headers, cookies, or full prompts.
#[derive(Debug, Error)]
pub enum PoolError {
    #[error("invalid pool config: {0}")]
    InvalidConfig(String),

    #[error("invalid request: {0}")]
    InvalidRequest(String),

    #[error("cli driver error: {0}")]
    CliDriver(String),

    #[error("worktree error: {0}")]
    Worktree(String),

    #[error("daemon error: {0}")]
    Daemon(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("toml parse error: {0}")]
    TomlParse(#[from] toml::de::Error),

    #[error("toml serialize error: {0}")]
    TomlSerialize(#[from] toml::ser::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("store error: {0}")]
    Store(#[from] axon_store::StoreError),

    #[error("empty output received from slot `{slot_id}`")]
    EmptyOutput { slot_id: String },

    #[error("output truncated by slot `{slot_id}` (finish_reason=length)")]
    OutputTruncated { slot_id: String },

    #[error("outbound payload blocked by L0 secret guard ({hit_count} hit(s): {categories:?})")]
    L0SecretBlocked {
        hit_count: usize,
        categories: Vec<String>,
    },

    #[error("no eligible endpoint available: {0}")]
    NoEligibleEndpoint(String),

    #[error("missing environment variable `{0}`")]
    MissingEnvVar(String),

    #[error("http error ({status:?}): {message}")]
    Http {
        status: Option<u16>,
        message: String,
    },

    #[error("tls error: {0}")]
    Tls(String),

    #[error("cancelled")]
    Cancelled,

    #[error("timeout")]
    Timeout,

    #[error("invalid provider response: {0}")]
    InvalidResponse(String),
}
