//! Core provider types, explicit mock vs live provenance, and unknown-cost representation.

use std::sync::atomic::AtomicBool;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Provenance tag distinguishing scripted/mock protocol tests from legacy adapter calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderSourceKind {
    Mock,
    LegacyAxonAdapter,
}

/// Explicit monetary/unit cost visibility. Missing cost is never coerced to zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CostVisibility {
    Known { unit: String, amount: u64 },
    Unknown { reason: String },
}

/// Usage telemetry returned by a provider call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageReport {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub usage_known: bool,
    pub cost: CostVisibility,
}

impl UsageReport {
    pub fn unknown(reason: impl Into<String>) -> Self {
        Self {
            prompt_tokens: None,
            completion_tokens: None,
            cached_tokens: None,
            total_tokens: None,
            usage_known: false,
            cost: CostVisibility::Unknown {
                reason: reason.into(),
            },
        }
    }
}

/// Single chat message in OpenAI-compatible format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
}

/// Request handed to a [`Provider`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderRequest {
    pub request_id: String,
    pub idempotency_key: Option<String>,
    pub model: String,
    pub messages: Vec<ChatMessage>,
    pub stream: bool,
    pub max_tokens: Option<u32>,
    pub timeout_ms: u64,
    pub max_cost_tier: String,
}

impl ProviderRequest {
    pub fn simple(
        request_id: impl Into<String>,
        model: impl Into<String>,
        prompt: impl Into<String>,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            idempotency_key: None,
            model: model.into(),
            messages: vec![ChatMessage {
                role: "user".into(),
                content: prompt.into(),
            }],
            stream: false,
            max_tokens: None,
            timeout_ms: 5_000,
            max_cost_tier: "free_pool".into(),
        }
    }
}

/// Streaming events delivered during an invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StreamEvent {
    Delta {
        chunk_id: Option<String>,
        text: String,
    },
    Usage(UsageReport),
    Done {
        finish_reason: String,
    },
}

/// Completed provider response with explicit provenance and deduplication metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderResponse {
    pub request_id: String,
    pub response_id: String,
    pub model: String,
    pub source_kind: ProviderSourceKind,
    pub text: String,
    pub finish_reason: String,
    pub usage: UsageReport,
    pub latency_ms: u64,
    pub deduplicated_chunks: u32,
    pub stream_events: Vec<StreamEvent>,
}

/// Typed provider failure modes.
#[derive(Debug, Error, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "snake_case")]
pub enum ProviderError {
    #[error("legacy adapter is disabled by default")]
    AdapterDisabled,

    #[error("paid cost tier `{requested}` is forbidden when allow_paid_fallback=false")]
    PaidTierForbidden { requested: String },

    #[error("request cancelled by caller")]
    Cancelled,

    #[error("request timed out")]
    Timeout,

    #[error(
        "stream truncated before completion (chunks_received={chunks_received}, partial_text_len={partial_text_len})"
    )]
    StreamTruncated {
        chunks_received: u32,
        partial_text_len: usize,
    },

    #[error("HTTP status {status}: {body}")]
    HttpStatus { status: u16, body: String },

    #[error("protocol error: {0}")]
    ProtocolError(String),

    #[error("network error: {0}")]
    Network(String),

    #[error(
        "circuit breaker open after {failures} consecutive failures (retry after {retry_after_ms}ms)"
    )]
    CircuitOpen { failures: u32, retry_after_ms: u64 },

    #[error("provider backpressure limiter exhausted")]
    BackpressureExhausted,
}

/// Minimal synchronous provider contract supporting streaming, cancellation, and explicit errors.
pub trait Provider: Send + Sync {
    fn name(&self) -> &str;
    fn source_kind(&self) -> ProviderSourceKind;
    fn invoke(
        &self,
        req: &ProviderRequest,
        cancel: &AtomicBool,
        on_event: &mut dyn FnMut(&StreamEvent),
    ) -> Result<ProviderResponse, ProviderError>;
}
