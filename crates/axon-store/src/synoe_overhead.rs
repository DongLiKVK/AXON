//! L07 lightweight-path overhead telemetry record validation and persistence helpers.
//!
//! Stores execution path, component enable/skip reasons, nullable monotonic stage
//! timings (missing timings remain `None`, never `0`), extra planning request counts,
//! outbound send counts, and compact content references. Rejects prompt bodies,
//! source code bodies, credentials, and raw tool outputs before writing.

use axon_core::{ExecutionPath, is_valid_sha256_hex};
use serde::{Deserialize, Serialize};

use crate::synoe_control::SynoeStoreError;

pub const MAX_OVERHEAD_ID_BYTES: usize = 128;
pub const MAX_OVERHEAD_REASON_BYTES: usize = 128;
pub const MAX_OVERHEAD_REF_BYTES: usize = 128;

const FORBIDDEN_SUBSTRINGS: &[&str] = &[
    "api_key",
    "access_token",
    "private_key",
    "raw_api_key",
    "password",
    "bearer ",
    "authorization:",
    "-----begin ",
    "prompt_body",
    "prompt_text",
    "system_prompt",
    "code_body",
    "tool_output",
    "stdout",
    "stderr",
    "diff_body",
    "secret=",
    "token=",
];

const PREFIXED_SECRET_TOKENS: &[(&str, usize)] =
    &[("sk-", 8), ("ghp_", 8), ("github_pat_", 8), ("akia", 8)];

fn has_prefixed_secret_token(lower: &str) -> Option<&'static str> {
    let bytes = lower.as_bytes();
    for &(prefix, min_tail) in PREFIXED_SECRET_TOKENS {
        let p_bytes = prefix.as_bytes();
        let mut search_from = 0usize;
        while let Some(rel) = lower[search_from..].find(prefix) {
            let idx = search_from + rel;
            let at_boundary = idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric();
            let tail = &bytes[idx + p_bytes.len()..];
            let tail_len = tail
                .iter()
                .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_' || **b == b'-')
                .count();
            if at_boundary && tail_len >= min_tail {
                return Some(prefix);
            }
            search_from = idx + 1;
        }
    }
    None
}

/// Component enable/skip decision with a concise, redacted reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ComponentDecision {
    Enabled { reason: String },
    Skipped { reason: String },
}

impl ComponentDecision {
    #[must_use]
    pub fn reason(&self) -> &str {
        match self {
            Self::Enabled { reason } | Self::Skipped { reason } => reason,
        }
    }

    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        matches!(self, Self::Enabled { .. })
    }
}

/// Optional monotonic stage durations in milliseconds.
///
/// Missing measurements MUST stay `None` and are persisted as SQL `NULL` (never `0`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct StageDurationsMs {
    pub route_ms: Option<u64>,
    pub plan_ms: Option<u64>,
    pub execute_ms: Option<u64>,
    pub verify_ms: Option<u64>,
    pub total_ms: Option<u64>,
}

/// L07 overhead telemetry record persisted in `synoe_overhead_records`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct OverheadRecord {
    pub record_id: String,
    pub run_id: String,
    pub task_id: String,
    pub execution_path: ExecutionPath,
    pub planning: ComponentDecision,
    pub memory: ComponentDecision,
    pub tools: ComponentDecision,
    pub isolation: ComponentDecision,
    pub verification: ComponentDecision,
    pub durations_ms: StageDurationsMs,
    pub extra_planning_requests: u32,
    pub outbound_send_count: u32,
    pub content_refs: Vec<String>,
    pub created_at_ms: u64,
}

fn reject(field: &str, reason: impl Into<String>) -> SynoeStoreError {
    SynoeStoreError::OverheadRejected {
        field: field.to_string(),
        reason: reason.into(),
    }
}

fn check_forbidden_markers(field: &str, text: &str) -> Result<(), SynoeStoreError> {
    let lower = text.to_ascii_lowercase();
    if let Some(marker) = FORBIDDEN_SUBSTRINGS.iter().find(|m| lower.contains(*m)) {
        return Err(reject(
            field,
            format!("contains forbidden body or credential marker `{marker}`"),
        ));
    }
    if let Some(prefix) = has_prefixed_secret_token(&lower) {
        return Err(reject(
            field,
            format!("contains forbidden credential token prefix `{prefix}`"),
        ));
    }
    Ok(())
}

fn validate_compact_id(field: &str, value: &str) -> Result<(), SynoeStoreError> {
    if value.is_empty() || value.trim() != value {
        return Err(reject(field, "must be non-empty without edge whitespace"));
    }
    if value.len() > MAX_OVERHEAD_ID_BYTES {
        return Err(reject(
            field,
            format!("exceeds max length {MAX_OVERHEAD_ID_BYTES} bytes"),
        ));
    }
    if value.chars().any(char::is_control) {
        return Err(reject(field, "must not contain control characters"));
    }
    check_forbidden_markers(field, value)
}

fn validate_reason(field: &str, decision: &ComponentDecision) -> Result<(), SynoeStoreError> {
    let text = decision.reason();
    if text.is_empty() || text.trim() != text {
        return Err(reject(
            field,
            "reason must be non-empty without edge whitespace",
        ));
    }
    if text.len() > MAX_OVERHEAD_REASON_BYTES {
        return Err(reject(
            field,
            format!("reason exceeds max length {MAX_OVERHEAD_REASON_BYTES} bytes"),
        ));
    }
    if text.contains('\n') || text.contains('\r') || text.chars().any(char::is_control) {
        return Err(reject(
            field,
            "reason must be single-line without control characters",
        ));
    }
    check_forbidden_markers(field, text)
}

fn validate_content_ref(index: usize, value: &str) -> Result<(), SynoeStoreError> {
    let field = format!("content_refs[{index}]");
    if is_valid_sha256_hex(value) {
        return Ok(());
    }
    if value.is_empty() || value.len() > MAX_OVERHEAD_REF_BYTES {
        return Err(reject(
            &field,
            format!("must be a 64-hex sha256 or compact ref <= {MAX_OVERHEAD_REF_BYTES} bytes"),
        ));
    }
    if value.contains("..") || value.contains('/') || value.contains('\\') {
        return Err(reject(&field, "must not contain filesystem path syntax"));
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
    {
        return Err(reject(
            &field,
            "non-digest ref may only contain ASCII alphanumeric or _-.: characters",
        ));
    }
    check_forbidden_markers(&field, value)
}

impl OverheadRecord {
    /// Validate that this record carries no prompts, code bodies, credentials, or raw outputs.
    pub fn validate(&self) -> Result<(), SynoeStoreError> {
        validate_compact_id("record_id", &self.record_id)?;
        validate_compact_id("run_id", &self.run_id)?;
        validate_compact_id("task_id", &self.task_id)?;
        validate_reason("planning.reason", &self.planning)?;
        validate_reason("memory.reason", &self.memory)?;
        validate_reason("tools.reason", &self.tools)?;
        validate_reason("isolation.reason", &self.isolation)?;
        validate_reason("verification.reason", &self.verification)?;
        for (idx, cref) in self.content_refs.iter().enumerate() {
            validate_content_ref(idx, cref)?;
        }
        Ok(())
    }
}
