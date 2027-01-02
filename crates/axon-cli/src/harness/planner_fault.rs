//! Structured planner fault diagnostics, redaction, retry gating, and bounded loopback HTTP POST.
//!
//! All enums serialize with `snake_case` names; diagnostic and reconciliation structs serialize
//! with `camelCase` field names. Error diagnostics never expose raw upstream bodies, headers,
//! credentials, or loopback host/port details, and never guess absent HTTP status codes or job IDs.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

#[path = "strict_json.rs"]
mod strict_json;

use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_CHUNK_HEADER_BYTES: u64 = 128;
const MAX_CHUNKS: usize = 4096;
const MAX_SUMMARY_BYTES: usize = 160;
const REDACTED_SUMMARY: &str = "upstream diagnostic details redacted";

/// Stage at which a planner call failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureStage {
    Preflight,
    Connect,
    Send,
    AwaitResponse,
    DecodeResponse,
    ValidatePlan,
    PersistReceipt,
}

impl FailureStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preflight => "preflight",
            Self::Connect => "connect",
            Self::Send => "send",
            Self::AwaitResponse => "await_response",
            Self::DecodeResponse => "decode_response",
            Self::ValidatePlan => "validate_plan",
            Self::PersistReceipt => "persist_receipt",
        }
    }
}

/// Stable machine-readable planner fault classification code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlannerFaultCode {
    InvalidRequest,
    AuthDenied,
    RateLimited,
    ServiceUnavailable,
    ConnectFailed,
    DisconnectedAfterSend,
    Timeout,
    InvalidResponse,
    EmptyPlan,
    InvalidPlan,
    BudgetBlocked,
    RecoveryBlocked,
}

impl PlannerFaultCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::AuthDenied => "auth_denied",
            Self::RateLimited => "rate_limited",
            Self::ServiceUnavailable => "service_unavailable",
            Self::ConnectFailed => "connect_failed",
            Self::DisconnectedAfterSend => "disconnected_after_send",
            Self::Timeout => "timeout",
            Self::InvalidResponse => "invalid_response",
            Self::EmptyPlan => "empty_plan",
            Self::InvalidPlan => "invalid_plan",
            Self::BudgetBlocked => "budget_blocked",
            Self::RecoveryBlocked => "recovery_blocked",
        }
    }
}

/// Server-side acceptance state for a planner attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcceptanceState {
    ConfirmedNotAccepted,
    Unknown,
    AcceptedFailed,
    AcceptedCompleted,
}

impl AcceptanceState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConfirmedNotAccepted => "confirmed_not_accepted",
            Self::Unknown => "unknown",
            Self::AcceptedFailed => "accepted_failed",
            Self::AcceptedCompleted => "accepted_completed",
        }
    }
}

/// Billing/token usage certainty for a planner attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageState {
    ZeroConfirmed,
    Known,
    Unknown,
}

impl UsageState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ZeroConfirmed => "zero_confirmed",
            Self::Known => "known",
            Self::Unknown => "unknown",
        }
    }
}

/// Operator-facing recommended next step for a planner fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecommendedAction {
    Retry,
    WaitAndRetry,
    Reconcile,
    FixInput,
    CheckAuth,
    CheckBudget,
    CheckService,
}

/// Reason why the retry evaluator refused further retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryStopReason {
    MaxRetriesZero,
    RetriesExhausted,
    AcceptanceUnknownNoRetry,
    NonRetryableFault,
    BudgetExceeded,
    BudgetUsageUnknown,
    RetryDeadlineExceeded,
}

impl RetryStopReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MaxRetriesZero => "max_retries_zero",
            Self::RetriesExhausted => "retries_exhausted",
            Self::AcceptanceUnknownNoRetry => "acceptance_unknown_no_retry",
            Self::NonRetryableFault => "non_retryable_fault",
            Self::BudgetExceeded => "budget_exceeded",
            Self::BudgetUsageUnknown => "budget_usage_unknown",
            Self::RetryDeadlineExceeded => "retry_deadline_exceeded",
        }
    }
}

/// Correlation fields required to reconcile a planner attempt after failure or restart.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconciliationIdentity {
    pub phase_id: String,
    pub attempt_id: String,
    pub idempotency_key: String,
    pub request_sha256: String,
    /// Only populated from a real server-returned job identifier; never fabricated.
    pub job_id: Option<String>,
}

/// Structured, redacted planner fault diagnostic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlannerFaultDiagnostic {
    pub reason_code: PlannerFaultCode,
    pub stage: FailureStage,
    /// Only populated from a strictly parsed HTTP status line or response code; never guessed.
    pub http_status: Option<u16>,
    pub request_sent: bool,
    pub acceptance_state: AcceptanceState,
    pub usage_state: UsageState,
    pub retryable: bool,
    pub retry_after_ms: Option<u64>,
    pub recommended_action: RecommendedAction,
    pub summary: String,
    pub original_failure_reason: Option<String>,
    pub retry_stop_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_usage: Option<Value>,
    pub reconciliation: ReconciliationIdentity,
}

impl PlannerFaultDiagnostic {
    /// Attach reconciliation metadata without mutating fault classification.
    pub fn with_reconciliation(mut self, reconciliation: ReconciliationIdentity) -> Self {
        self.reconciliation = reconciliation;
        self
    }

    /// Record why retries stopped while preserving the original failure reason.
    pub fn apply_retry_stop(mut self, decision: &RetryDecision) -> Self {
        if let RetryDecision::Stop {
            original_failure_reason,
            retry_stop_reason,
            ..
        } = decision
        {
            self.original_failure_reason = Some(original_failure_reason.clone());
            self.retry_stop_reason = Some(retry_stop_reason.clone());
        }
        self
    }
}

/// Policy bounding planner retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPolicy {
    pub max_retries: u8,
    pub base_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub deadline_ms: u64,
    pub verified_server_idempotent: bool,
}

/// Outcome of evaluating whether another retry attempt is allowed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryDecision {
    RetryAfter {
        delay_ms: u64,
    },
    Stop {
        reason: RetryStopReason,
        original_failure_reason: String,
        retry_stop_reason: String,
    },
}

/// Extract a real server-returned job identifier if present; never fabricates one.
pub fn extract_server_job_id(payload: &Value) -> Option<String> {
    payload
        .get("jobId")
        .or_else(|| payload.get("job_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128 && !s.bytes().any(|b| b < 0x20 || b == 0x7f))
        .map(str::to_owned)
}

/// Strictly parse a 3-digit HTTP/1.0 or HTTP/1.1 status code in `100..=599`.
pub fn parse_http_status_code(status_line: &str) -> Option<u16> {
    let line = status_line.trim_end_matches(['\r', '\n']);
    let rest = line
        .strip_prefix("HTTP/1.1 ")
        .or_else(|| line.strip_prefix("HTTP/1.0 "))?;
    let code_token = rest.split([' ', '\t']).next()?;
    let bytes = code_token.as_bytes();
    if bytes.len() != 3 || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let code = code_token.parse::<u16>().ok()?;
    (100..=599).contains(&code).then_some(code)
}

/// Parse an integer-seconds `Retry-After` header value and cap it at `max_cap_ms`.
pub fn parse_retry_after_ms(header_val: &str, max_cap_ms: u64) -> Option<u64> {
    let trimmed = header_val.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let ms = match trimmed.parse::<u64>() {
        Ok(secs) => secs.saturating_mul(1000),
        Err(_) => max_cap_ms,
    };
    Some(ms.min(max_cap_ms))
}

/// Strip secrets, headers, bodies, URLs, IPv4/IPv6 addresses, and port patterns.
/// Any unsafe text is replaced with a clean static summary.
pub fn redact_diagnostic_text(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "no diagnostic detail".to_string();
    }
    if trimmed.len() > MAX_SUMMARY_BYTES {
        return REDACTED_SUMMARY.to_string();
    }
    let scan = scan_outbound_text(trimmed, OutboundSecretPolicy::Redact);
    if !scan.is_clean() || contains_unsafe_diagnostic_pattern(trimmed) {
        return REDACTED_SUMMARY.to_string();
    }
    trimmed.to_string()
}

fn contains_unsafe_diagnostic_pattern(text: &str) -> bool {
    if text
        .bytes()
        .any(|b| b < 0x20 || b == 0x7f || matches!(b, b'{' | b'}' | b'[' | b']'))
    {
        return true;
    }
    let lower = text.to_ascii_lowercase();
    const FORBIDDEN_SUBSTRINGS: &[&str] = &[
        "secret_",
        "sk-",
        "bearer ",
        "authorization",
        "x-api-key",
        "http://",
        "https://",
        "ws://",
        "wss://",
        "127.0.0.1",
        "localhost:",
        "::1",
    ];
    if FORBIDDEN_SUBSTRINGS.iter().any(|pat| lower.contains(pat)) {
        return true;
    }
    contains_ipv4(&lower) || contains_ipv6(&lower) || contains_colon_port(&lower)
}

fn contains_ipv4(text: &str) -> bool {
    for token in text.split(|c: char| !c.is_ascii_digit() && c != '.') {
        let mut parts = token.split('.');
        let mut count = 0usize;
        let mut all_valid = true;
        for part in &mut parts {
            count += 1;
            if part.is_empty() || part.len() > 3 || part.parse::<u8>().is_err() {
                all_valid = false;
                break;
            }
        }
        if count == 4 && all_valid {
            return true;
        }
    }
    false
}

fn contains_ipv6(text: &str) -> bool {
    for token in text.split(|c: char| !c.is_ascii_hexdigit() && c != ':') {
        let colons = token.bytes().filter(|&b| b == b':').count();
        if colons >= 2 && token.len() >= 3 {
            return true;
        }
    }
    false
}

fn contains_colon_port(text: &str) -> bool {
    let bytes = text.as_bytes();
    for (idx, &b) in bytes.iter().enumerate() {
        if b == b':' && idx > 0 && idx + 1 < bytes.len() {
            let mut end = idx + 1;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if end > idx + 1 {
                let digits = &bytes[idx + 1..end];
                if let Ok(port_str) = std::str::from_utf8(digits)
                    && let Ok(port) = port_str.parse::<u16>()
                    && port > 0
                {
                    return true;
                }
            }
        }
    }
    false
}

/// Classify a strictly parsed non-200 HTTP status code into a planner fault diagnostic.
pub fn classify_http_status(
    status: u16,
    retry_after_ms: Option<u64>,
    server_idempotent: bool,
) -> PlannerFaultDiagnostic {
    let (reason_code, acceptance_state, usage_state, retryable, action, out_retry_after, summary) =
        match status {
            400 | 422 => (
                PlannerFaultCode::InvalidRequest,
                AcceptanceState::ConfirmedNotAccepted,
                UsageState::ZeroConfirmed,
                false,
                RecommendedAction::FixInput,
                None,
                format!("planner rejected request with HTTP {status}"),
            ),
            401 | 403 => (
                PlannerFaultCode::AuthDenied,
                AcceptanceState::ConfirmedNotAccepted,
                UsageState::ZeroConfirmed,
                false,
                RecommendedAction::CheckAuth,
                None,
                format!("planner denied authentication with HTTP {status}"),
            ),
            429 => (
                PlannerFaultCode::RateLimited,
                AcceptanceState::ConfirmedNotAccepted,
                UsageState::ZeroConfirmed,
                true,
                RecommendedAction::WaitAndRetry,
                retry_after_ms,
                "planner rate limited request with HTTP 429".to_string(),
            ),
            500 | 502 | 503 | 504 => (
                PlannerFaultCode::ServiceUnavailable,
                AcceptanceState::Unknown,
                UsageState::Unknown,
                server_idempotent,
                if server_idempotent {
                    RecommendedAction::WaitAndRetry
                } else {
                    RecommendedAction::Reconcile
                },
                retry_after_ms,
                format!("planner service returned HTTP {status}"),
            ),
            _ => (
                PlannerFaultCode::InvalidResponse,
                AcceptanceState::Unknown,
                UsageState::Unknown,
                false,
                RecommendedAction::Reconcile,
                None,
                format!("planner returned unexpected HTTP {status}"),
            ),
        };
    PlannerFaultDiagnostic {
        reason_code,
        stage: FailureStage::AwaitResponse,
        http_status: Some(status),
        request_sent: true,
        acceptance_state,
        usage_state,
        retryable,
        retry_after_ms: out_retry_after,
        recommended_action: action,
        summary,
        original_failure_reason: None,
        retry_stop_reason: None,
        reported_usage: None,
        reconciliation: ReconciliationIdentity::default(),
    }
}

/// Classify a transport-level I/O failure with strict pre-send vs post-send semantics.
pub fn classify_transport_io(
    stage: FailureStage,
    request_sent: bool,
    is_timeout: bool,
) -> PlannerFaultDiagnostic {
    if !request_sent {
        let (reason_code, out_stage, summary) = if is_timeout {
            (
                PlannerFaultCode::Timeout,
                FailureStage::Connect,
                "planner connection timed out before request was sent",
            )
        } else {
            (
                PlannerFaultCode::ConnectFailed,
                stage,
                "planner connection failed before request was sent",
            )
        };
        return PlannerFaultDiagnostic {
            reason_code,
            stage: out_stage,
            http_status: None,
            request_sent: false,
            acceptance_state: AcceptanceState::ConfirmedNotAccepted,
            usage_state: UsageState::ZeroConfirmed,
            retryable: true,
            retry_after_ms: None,
            recommended_action: RecommendedAction::Retry,
            summary: summary.to_string(),
            original_failure_reason: None,
            retry_stop_reason: None,
            reported_usage: None,
            reconciliation: ReconciliationIdentity::default(),
        };
    }

    let (reason_code, summary) = if is_timeout {
        (
            PlannerFaultCode::Timeout,
            "planner response timed out after request was sent",
        )
    } else {
        (
            PlannerFaultCode::DisconnectedAfterSend,
            "planner connection dropped after request was sent",
        )
    };
    PlannerFaultDiagnostic {
        reason_code,
        stage: FailureStage::AwaitResponse,
        http_status: None,
        request_sent: true,
        acceptance_state: AcceptanceState::Unknown,
        usage_state: UsageState::Unknown,
        retryable: false,
        retry_after_ms: None,
        recommended_action: RecommendedAction::Reconcile,
        summary: summary.to_string(),
        original_failure_reason: None,
        retry_stop_reason: None,
        reported_usage: None,
        reconciliation: ReconciliationIdentity::default(),
    }
}

/// Classify an invalid or malformed response payload received from the planner.
pub fn classify_invalid_response(
    detail_code: &str,
    accepted_usage: UsageState,
) -> PlannerFaultDiagnostic {
    let safe_detail = redact_diagnostic_text(detail_code);
    PlannerFaultDiagnostic {
        reason_code: PlannerFaultCode::InvalidResponse,
        stage: FailureStage::DecodeResponse,
        http_status: None,
        request_sent: true,
        acceptance_state: AcceptanceState::AcceptedFailed,
        usage_state: accepted_usage,
        retryable: false,
        retry_after_ms: None,
        recommended_action: RecommendedAction::Reconcile,
        summary: format!("invalid planner response: {safe_detail}"),
        original_failure_reason: None,
        retry_stop_reason: None,
        reported_usage: None,
        reconciliation: ReconciliationIdentity::default(),
    }
}

/// Classify a decoded planner response containing an empty task plan.
pub fn classify_empty_plan(accepted_usage: UsageState) -> PlannerFaultDiagnostic {
    PlannerFaultDiagnostic {
        reason_code: PlannerFaultCode::EmptyPlan,
        stage: FailureStage::ValidatePlan,
        http_status: None,
        request_sent: true,
        acceptance_state: AcceptanceState::AcceptedFailed,
        usage_state: accepted_usage,
        retryable: false,
        retry_after_ms: None,
        recommended_action: RecommendedAction::FixInput,
        summary: "planner returned an empty plan with zero tasks".to_string(),
        original_failure_reason: None,
        retry_stop_reason: None,
        reported_usage: None,
        reconciliation: ReconciliationIdentity::default(),
    }
}

/// Evaluate whether a failed planner attempt may be retried under `policy` and budget status.
pub fn evaluate_retry_decision(
    diag: &PlannerFaultDiagnostic,
    policy: &RetryPolicy,
    attempt: u8,
    elapsed_ms: u64,
    budget_allows: Result<(), &str>,
) -> RetryDecision {
    let original = diag
        .original_failure_reason
        .clone()
        .unwrap_or_else(|| diag.reason_code.as_str().to_string());
    let stop = |reason: RetryStopReason| RetryDecision::Stop {
        reason,
        original_failure_reason: original.clone(),
        retry_stop_reason: reason.as_str().to_string(),
    };

    if policy.max_retries == 0 {
        return stop(RetryStopReason::MaxRetriesZero);
    }
    if diag.acceptance_state == AcceptanceState::Unknown && !policy.verified_server_idempotent {
        return stop(RetryStopReason::AcceptanceUnknownNoRetry);
    }
    if !diag.retryable {
        return stop(RetryStopReason::NonRetryableFault);
    }
    if attempt > policy.max_retries {
        return stop(RetryStopReason::RetriesExhausted);
    }
    if let Err(code) = budget_allows {
        if code == "budget_usage_unknown" {
            return stop(RetryStopReason::BudgetUsageUnknown);
        }
        return stop(RetryStopReason::BudgetExceeded);
    }

    let shift = u32::from(attempt.saturating_sub(1).min(16));
    let exp_backoff = policy.base_backoff_ms.saturating_mul(1u64 << shift);
    let delay_ms = diag
        .retry_after_ms
        .map_or(exp_backoff, |ra| exp_backoff.max(ra))
        .min(policy.max_backoff_ms);
    if elapsed_ms.saturating_add(delay_ms) > policy.deadline_ms {
        return stop(RetryStopReason::RetryDeadlineExceeded);
    }

    RetryDecision::RetryAfter { delay_ms }
}

struct DeadlineReader {
    stream: TcpStream,
    deadline: Instant,
}

impl Read for DeadlineReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ErrorKind::TimedOut.into());
        }
        self.stream.set_read_timeout(Some(remaining))?;
        self.stream.read(buf)
    }
}

fn is_io_timeout(err: &std::io::Error) -> bool {
    matches!(err.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock)
}

fn has_header_control_chars(val: &str) -> bool {
    val.bytes().any(|b| b < 0x20 || b == 0x7f)
}

fn preflight_error(summary: &str, recon: ReconciliationIdentity) -> PlannerFaultDiagnostic {
    PlannerFaultDiagnostic {
        reason_code: PlannerFaultCode::InvalidRequest,
        stage: FailureStage::Preflight,
        http_status: None,
        request_sent: false,
        acceptance_state: AcceptanceState::ConfirmedNotAccepted,
        usage_state: UsageState::ZeroConfirmed,
        retryable: false,
        retry_after_ms: None,
        recommended_action: RecommendedAction::FixInput,
        summary: summary.to_string(),
        original_failure_reason: None,
        retry_stop_reason: None,
        reported_usage: None,
        reconciliation: recon,
    }
}

fn build_http_request(
    addr: SocketAddr,
    path: &str,
    auth_header: Option<&str>,
    idempotency_key: Option<&str>,
    body_len: usize,
) -> Result<String, &'static str> {
    if !addr.ip().is_loopback() {
        return Err("only loopback planner endpoints are permitted");
    }
    if !path.starts_with('/') || has_header_control_chars(path) {
        return Err("invalid planner request path");
    }
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {body_len}\r\nConnection: close\r\n"
    );
    if let Some(auth) = auth_header {
        if has_header_control_chars(auth) {
            return Err("invalid authorization header value");
        }
        if auth.to_ascii_lowercase().starts_with("authorization:") {
            req.push_str(auth);
            req.push_str("\r\n");
        } else {
            req.push_str("Authorization: ");
            req.push_str(auth);
            req.push_str("\r\n");
        }
    }
    if let Some(key) = idempotency_key {
        if key.is_empty() || has_header_control_chars(key) {
            return Err("invalid idempotency key header value");
        }
        req.push_str("Idempotency-Key: ");
        req.push_str(key);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");
    Ok(req)
}

struct ParsedHeaders {
    content_length: Option<usize>,
    chunked: bool,
    retry_after_ms: Option<u64>,
}

fn read_headers(
    reader: &mut std::io::Take<BufReader<DeadlineReader>>,
    initial_bytes: usize,
    max_retry_after_ms: u64,
) -> Result<ParsedHeaders, (bool, &'static str)> {
    let mut total = initial_bytes;
    let mut content_length = None;
    let mut chunked = false;
    let mut retry_after_ms = None;
    loop {
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .map_err(|e| (is_io_timeout(&e), "header_read_failed"))?;
        total = total.saturating_add(n);
        if n == 0 {
            return Err((false, "truncated_headers"));
        }
        if line == "\r\n" || line == "\n" {
            return Ok(ParsedHeaders {
                content_length,
                chunked,
                retry_after_ms,
            });
        }
        if total >= MAX_HEADER_BYTES {
            return Err((false, "oversized_headers"));
        }
        let Some((name, val)) = line.split_once(':') else {
            return Err((false, "malformed_header"));
        };
        let key = name.trim();
        let val = val.trim();
        if key.eq_ignore_ascii_case("retry-after") {
            retry_after_ms = parse_retry_after_ms(val, max_retry_after_ms);
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            if chunked || !val.eq_ignore_ascii_case("chunked") {
                return Err((false, "unsupported_transfer_encoding"));
            }
            chunked = true;
        } else if key.eq_ignore_ascii_case("content-length") {
            let Ok(len) = val.parse::<usize>() else {
                return Err((false, "invalid_content_length"));
            };
            if content_length.replace(len).is_some() {
                return Err((false, "duplicate_content_length"));
            }
        }
    }
}

fn read_chunked_body(reader: &mut impl BufRead) -> Result<Vec<u8>, (Option<bool>, &'static str)> {
    let mut body = Vec::new();
    for _ in 0..MAX_CHUNKS {
        let mut header = String::new();
        let n = reader
            .by_ref()
            .take(MAX_CHUNK_HEADER_BYTES)
            .read_line(&mut header)
            .map_err(|e| (Some(is_io_timeout(&e)), "chunk_read_failed"))?;
        if n == 0 {
            return Err((Some(false), "truncated_chunk_header"));
        }
        let Some(size_line) = header.strip_suffix("\r\n") else {
            return Err((None, "invalid_chunk_delimiter"));
        };
        let size_token = size_line.split(';').next().unwrap_or("");
        let Ok(len) = usize::from_str_radix(size_token, 16) else {
            return Err((None, "invalid_chunk_length"));
        };
        if len > MAX_BODY_BYTES.saturating_sub(body.len()) {
            return Err((None, "oversized_response_body"));
        }
        let start = body.len();
        body.resize(start + len, 0);
        let mut delimiter = [0u8; 2];
        reader
            .read_exact(&mut body[start..])
            .and_then(|()| reader.read_exact(&mut delimiter))
            .map_err(|e| (Some(is_io_timeout(&e)), "truncated_chunk"))?;
        if delimiter != *b"\r\n" {
            return Err((None, "invalid_chunk_boundary"));
        }
        if len == 0 {
            return Ok(body);
        }
    }
    Err((None, "too_many_chunks"))
}

fn read_response_body(
    reader: &mut BufReader<DeadlineReader>,
    headers: &ParsedHeaders,
) -> Result<Vec<u8>, (Option<bool>, &'static str)> {
    match (headers.chunked, headers.content_length) {
        (true, None) => read_chunked_body(reader),
        (false, Some(len)) if len <= MAX_BODY_BYTES => {
            let mut body = vec![0u8; len];
            reader
                .read_exact(&mut body)
                .map_err(|e| (Some(is_io_timeout(&e)), "truncated_response_body"))?;
            Ok(body)
        }
        (false, Some(_)) => Err((None, "oversized_response_body")),
        _ => Err((None, "unsupported_response_framing")),
    }
}

fn read_non_200_body(
    reader: &mut BufReader<DeadlineReader>,
    headers: &ParsedHeaders,
) -> Result<Vec<u8>, &'static str> {
    read_response_body(reader, headers).map_err(|(io_timeout, detail)| {
        if io_timeout == Some(true) {
            "response_body_timeout"
        } else {
            detail
        }
    })
}

fn unknown_usage_payload() -> Value {
    json!({"usageKnown": false, "usageComplete": false, "costKnown": false})
}

fn collect_u64_aliases_strict(candidates: &[Option<&Value>]) -> (Option<u64>, bool) {
    let mut max_seen: Option<u64> = None;
    let mut conflict = false;
    for candidate in candidates.iter().copied().flatten() {
        if candidate.is_null() {
            continue;
        }
        if let Some(val) = candidate.as_u64() {
            if max_seen.is_some_and(|prev| prev != val) {
                conflict = true;
            }
            max_seen = Some(max_seen.map_or(val, |prev| prev.max(val)));
        } else {
            conflict = true;
        }
    }
    (max_seen, conflict)
}

fn collect_bool_aliases_strict(candidates: &[Option<&Value>]) -> (Option<bool>, bool) {
    let mut seen: Option<bool> = None;
    let mut conflict = false;
    for candidate in candidates.iter().copied().flatten() {
        if candidate.is_null() {
            continue;
        }
        if let Some(val) = candidate.as_bool() {
            if seen.is_some_and(|prev| prev != val) {
                conflict = true;
                seen = Some(false);
            } else if seen.is_none() {
                seen = Some(val);
            }
        } else {
            conflict = true;
        }
    }
    (seen, conflict)
}

fn force_unknown_non_200(diag: &mut PlannerFaultDiagnostic, reason_detail: &str, reported: Value) {
    diag.acceptance_state = AcceptanceState::Unknown;
    diag.usage_state = UsageState::Unknown;
    diag.retryable = false;
    diag.recommended_action = RecommendedAction::Reconcile;
    diag.summary = format!(
        "planner returned HTTP {} with {reason_detail}",
        diag.http_status.unwrap_or(0)
    );
    diag.reported_usage = Some(reported);
}

fn apply_non_200_usage(diag: &mut PlannerFaultDiagnostic, body_res: Result<&[u8], &'static str>) {
    let bytes = match body_res {
        Ok(bytes) => bytes,
        Err(detail) => {
            force_unknown_non_200(
                diag,
                &format!("incomplete or unreadable response body ({detail})"),
                unknown_usage_payload(),
            );
            return;
        }
    };
    if bytes.is_empty() {
        return;
    }
    let val = match strict_json::parse_json_no_duplicate_keys(bytes) {
        Ok(val) => val,
        Err(strict_json::StrictJsonError::DuplicateKey) => {
            force_unknown_non_200(
                diag,
                "ambiguous duplicate JSON keys",
                json!({"usageKnown": false, "usageComplete": false, "usageConflict": true, "costKnown": false}),
            );
            return;
        }
        Err(strict_json::StrictJsonError::Malformed) => {
            force_unknown_non_200(diag, "unparseable response body", unknown_usage_payload());
            return;
        }
    };
    if !val.is_object() {
        force_unknown_non_200(diag, "unparseable response body", unknown_usage_payload());
        return;
    }
    let Some(raw_usage) = val.get("usage").filter(|u| !u.is_null()) else {
        return;
    };
    let Some(obj) = raw_usage.as_object() else {
        force_unknown_non_200(
            diag,
            "non-zero, incomplete, or conflicting usage",
            json!({"usageKnown": false, "usageComplete": false, "usageConflict": true, "costKnown": false}),
        );
        return;
    };
    apply_non_200_usage_object(diag, obj);
}

fn apply_non_200_usage_object(
    diag: &mut PlannerFaultDiagnostic,
    obj: &serde_json::Map<String, Value>,
) {
    let bad_details = ["prompt_tokens_details", "promptTokensDetails"]
        .iter()
        .any(|k| obj.get(*k).is_some_and(|v| !v.is_null() && !v.is_object()));
    let d_snake = obj
        .get("prompt_tokens_details")
        .and_then(Value::as_object)
        .and_then(|d| d.get("cached_tokens"));
    let d_camel = obj
        .get("promptTokensDetails")
        .and_then(Value::as_object)
        .and_then(|d| d.get("cachedTokens"));
    let (prompt, c_p) =
        collect_u64_aliases_strict(&[obj.get("promptTokens"), obj.get("prompt_tokens")]);
    let (completion, c_c) =
        collect_u64_aliases_strict(&[obj.get("completionTokens"), obj.get("completion_tokens")]);
    let (total, c_t) =
        collect_u64_aliases_strict(&[obj.get("totalTokens"), obj.get("total_tokens")]);
    let (cached, c_ca) = collect_u64_aliases_strict(&[
        obj.get("cachedPromptTokens"),
        obj.get("cached_prompt_tokens"),
        obj.get("cachedTokens"),
        obj.get("cached_tokens"),
        d_snake,
        d_camel,
    ]);
    let (partial_floor, c_pf) =
        collect_u64_aliases_strict(&[obj.get("partialKnownFloor"), obj.get("partial_known_floor")]);
    let (known, c_k) =
        collect_bool_aliases_strict(&[obj.get("usageKnown"), obj.get("usage_known")]);
    let (complete, c_co) =
        collect_bool_aliases_strict(&[obj.get("usageComplete"), obj.get("usage_complete")]);
    let prior_conflict = obj
        .get("usageConflict")
        .is_some_and(|v| !v.is_null() && v.as_bool() != Some(false));
    let cross_flag = matches!(
        (known, complete),
        (Some(true), Some(false)) | (Some(false), Some(true))
    );
    let any_conflict = bad_details
        || c_p
        || c_c
        || c_t
        || c_ca
        || c_pf
        || c_k
        || c_co
        || prior_conflict
        || cross_flag;
    let sum_pc = prompt.zip(completion).map(|(p, c)| p.saturating_add(c));
    let sum_cc = cached.zip(completion).map(|(cp, c)| cp.saturating_add(c));
    let floor = [
        total,
        sum_pc,
        sum_cc,
        prompt,
        completion,
        cached,
        partial_floor,
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or(0);
    let is_confirmed_zero = !any_conflict
        && known != Some(false)
        && complete != Some(false)
        && floor == 0
        && (total == Some(0) || (prompt == Some(0) && completion == Some(0)));
    if is_confirmed_zero {
        diag.reported_usage = Some(json!({
            "promptTokens": prompt.unwrap_or(0),
            "completionTokens": completion.unwrap_or(0),
            "totalTokens": 0,
            "usageKnown": true,
            "costKnown": false
        }));
        return;
    }
    let mut map = serde_json::Map::new();
    map.insert("promptTokens".into(), json!(prompt));
    map.insert("cachedPromptTokens".into(), json!(cached));
    map.insert("completionTokens".into(), json!(completion));
    map.insert("totalTokens".into(), json!(total));
    if floor > 0 {
        map.insert("partialKnownFloor".into(), json!(floor));
    }
    map.insert("usageKnown".into(), json!(false));
    map.insert("usageComplete".into(), json!(false));
    map.insert("usageConflict".into(), json!(true));
    map.insert("costKnown".into(), json!(false));
    force_unknown_non_200(
        diag,
        "non-zero, incomplete, or conflicting usage",
        Value::Object(map),
    );
}

fn connect_and_send(
    addr: SocketAddr,
    req_head: &str,
    body: &[u8],
    timeout: Duration,
    deadline: Instant,
    on_sent: impl FnOnce(),
) -> Result<TcpStream, (FailureStage, bool, bool)> {
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .map_err(|e| (FailureStage::Connect, false, is_io_timeout(&e)))?;
    if stream.peer_addr().ok() != Some(addr) {
        return Err((FailureStage::Connect, false, false));
    }
    let write_remaining = deadline.saturating_duration_since(Instant::now());
    if write_remaining.is_zero() {
        return Err((FailureStage::Connect, false, true));
    }
    stream
        .set_write_timeout(Some(write_remaining))
        .map_err(|_| (FailureStage::Connect, false, false))?;
    let mut wire = Vec::with_capacity(req_head.len() + body.len());
    wire.extend_from_slice(req_head.as_bytes());
    wire.extend_from_slice(body);
    stream
        .write_all(&wire)
        .and_then(|()| stream.flush())
        .map_err(|e| (FailureStage::Send, true, is_io_timeout(&e)))?;
    on_sent();
    Ok(stream)
}

/// Execute a bounded HTTP/1.1 POST to a loopback endpoint with strict fault classification.
///
/// Fires `on_sent` immediately after all request bytes are written and flushed. Never leaks
/// upstream response bodies, headers, credentials, or raw endpoint addresses in diagnostics.
#[allow(clippy::too_many_arguments, clippy::result_large_err)]
pub fn execute_checked_http_post(
    addr: SocketAddr,
    path: &str,
    auth_header: Option<&str>,
    idempotency_key: Option<&str>,
    body: &[u8],
    timeout: Duration,
    max_retry_after_ms: u64,
    on_sent: impl FnOnce(),
) -> Result<Value, PlannerFaultDiagnostic> {
    let recon = ReconciliationIdentity {
        idempotency_key: idempotency_key.unwrap_or_default().to_string(),
        ..ReconciliationIdentity::default()
    };
    let req_head = build_http_request(addr, path, auth_header, idempotency_key, body.len())
        .map_err(|msg| preflight_error(msg, recon.clone()))?;
    let deadline = Instant::now() + timeout;
    let stream = connect_and_send(addr, &req_head, body, timeout, deadline, on_sent).map_err(
        |(stage, sent, timed_out)| {
            classify_transport_io(stage, sent, timed_out).with_reconciliation(recon.clone())
        },
    )?;

    let mut reader =
        BufReader::new(DeadlineReader { stream, deadline }).take(MAX_HEADER_BYTES as u64);
    let mut status_line = String::new();
    let status_len = reader.read_line(&mut status_line).map_err(|e| {
        classify_transport_io(FailureStage::AwaitResponse, true, is_io_timeout(&e))
            .with_reconciliation(recon.clone())
    })?;
    if status_len == 0 {
        return Err(
            classify_transport_io(FailureStage::AwaitResponse, true, false)
                .with_reconciliation(recon),
        );
    }
    let Some(status) = parse_http_status_code(&status_line) else {
        return Err(
            classify_invalid_response("malformed_http_status", UsageState::Unknown)
                .with_reconciliation(recon),
        );
    };

    let header_result = read_headers(&mut reader, status_len, max_retry_after_ms);
    if status != 200 {
        let diag = match header_result {
            Ok(headers) => {
                let mut diag = classify_http_status(status, headers.retry_after_ms, false)
                    .with_reconciliation(recon);
                let mut inner = reader.into_inner();
                let body_res = read_non_200_body(&mut inner, &headers);
                apply_non_200_usage(&mut diag, body_res.as_deref().map_err(|e| *e));
                diag
            }
            Err(_) => {
                let mut diag = classify_http_status(status, None, false).with_reconciliation(recon);
                force_unknown_non_200(
                    &mut diag,
                    "incomplete or malformed headers",
                    unknown_usage_payload(),
                );
                diag
            }
        };
        return Err(diag);
    }

    let headers = header_result.map_err(|(timed_out, detail)| {
        if timed_out {
            classify_transport_io(FailureStage::AwaitResponse, true, true)
                .with_reconciliation(recon.clone())
        } else {
            classify_invalid_response(detail, UsageState::Unknown)
                .with_reconciliation(recon.clone())
        }
    })?;
    let mut inner = reader.into_inner();
    let resp_body =
        read_response_body(&mut inner, &headers).map_err(
            |(io_timeout, detail)| match io_timeout {
                Some(is_timeout) => {
                    classify_transport_io(FailureStage::AwaitResponse, true, is_timeout)
                        .with_reconciliation(recon.clone())
                }
                None => classify_invalid_response(detail, UsageState::Unknown)
                    .with_reconciliation(recon.clone()),
            },
        )?;
    match strict_json::parse_json_no_duplicate_keys(&resp_body) {
        Ok(val) => Ok(val),
        Err(strict_json::StrictJsonError::DuplicateKey) => {
            let mut diag = classify_invalid_response("duplicate_json_key", UsageState::Unknown)
                .with_reconciliation(recon);
            diag.reported_usage = Some(json!({
                "usageKnown": false,
                "usageComplete": false,
                "usageConflict": true,
                "costKnown": false
            }));
            Err(diag)
        }
        Err(strict_json::StrictJsonError::Malformed) => Err(classify_invalid_response(
            "malformed_json",
            UsageState::Unknown,
        )
        .with_reconciliation(recon)),
    }
}
