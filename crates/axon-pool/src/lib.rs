//! Pure-Rust compute pool foundation for AXON.
//!
//! Provides strict non-secret TOML configuration, read-only legacy `preferences.json` import,
//! HTTP/1.1 + HTTPS (`rustls` + `ring` + `webpki-root-certs`) OpenAI-compatible completion client,
//! SQLite WAL dispatch/health ledger, and a cost-capped, circuit-breaking scheduler.

pub mod config;
pub mod http;
pub mod ledger;
pub mod legacy_import;
pub mod scheduler;

pub use config::{
    CliAccountConfig, CostTier, EndpointConfig, PoolConfig, PoolPolicy, default_config_path,
    default_ledger_path, load_config, save_config,
};
pub use http::{
    EndpointCallResult, ParsedUrl, build_tls_config, parse_endpoint_url, post_openai_chat,
};
pub use ledger::{
    DispatchFinish, DispatchLogEntry, DispatchStart, LedgerSummary, PoolLedger, SlotHealth,
};
pub use legacy_import::{ImportSummary, import_legacy_preferences};
pub use scheduler::{
    CliSlotStatus, DispatchReceipt, DispatchRequest, EndpointSlotStatus, PoolScheduler,
    PoolStatusReport, wall_now_ms,
};

use thiserror::Error;

/// Errors returned by `axon-pool`.
///
/// Error strings never include API key values, authorization headers, cookies, or full prompts.
#[derive(Debug, Error)]
pub enum PoolError {
    #[error("invalid pool config: {0}")]
    InvalidConfig(String),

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
