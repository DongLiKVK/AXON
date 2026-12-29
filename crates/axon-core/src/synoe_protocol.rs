//! Synoe v1 protocol envelope validation, content references, and zero-call routing
//! (V1.1.2 §10.1, §10.6, §12.5, §14.6).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::types::validate_id;

pub const SYNOE_PROTOCOL_VERSION: u32 = 1;
pub const SYNOE_CONTRACT_VERSION: &str = "v1.1.2";
pub const LEGACY_STAGE_MAX_BYTES: usize = 6144;

/// Scope of the legacy 6,144-byte ceiling, aligned with
/// `crates/axon-cli/src/harness/pool.rs:23` (`MAX_DISPATCH_PROMPT_BYTES = 6_144`) and V1.1.2 §14.6.
///
/// Measures the complete serialized UTF-8 byte length (not character count; CJK characters occupy
/// 3 UTF-8 bytes each), checked prior to dispatch without silent truncation or rework cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadSizeScope {
    LegacyStageSerializedUtf8Envelope,
}

/// Check that a serialized UTF-8 envelope fits within `LEGACY_STAGE_MAX_BYTES` (6,144 bytes).
pub fn check_legacy_stage_utf8_limit(raw: &[u8]) -> Result<usize, SynoeProtocolError> {
    if raw.len() > LEGACY_STAGE_MAX_BYTES {
        return Err(SynoeProtocolError::PayloadTooLarge {
            byte_len: raw.len(),
            max_bytes: LEGACY_STAGE_MAX_BYTES,
        });
    }
    Ok(raw.len())
}

/// Public wire aliases mapped onto canonical [`ALLOWED_ENVELOPE_KINDS`] names.
pub const PUBLIC_COMMAND_KIND_ALIASES: &[(&str, &str)] = &[("stop", "stop_execution")];

/// Canonical command kinds supported by Synoe v1 managed envelopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedCommandKind {
    SubmitTask,
    ReserveRequest,
    RecordIntent,
    ReconcileIntent,
    StopExecution,
    PauseTask,
    ResumeTask,
    RecordAcceptance,
    ExportArtifact,
    ReconcileUsage,
    ScheduleDag,
    ReworkAttribution,
}

impl ManagedCommandKind {
    /// Parse either a canonical envelope `kind` or an approved public alias (e.g. `"stop"`).
    #[must_use]
    pub fn parse_kind(kind: &str) -> Option<Self> {
        match kind {
            "submit_task" => Some(Self::SubmitTask),
            "reserve_request" => Some(Self::ReserveRequest),
            "record_intent" => Some(Self::RecordIntent),
            "reconcile_intent" => Some(Self::ReconcileIntent),
            "stop" | "stop_execution" => Some(Self::StopExecution),
            "pause_task" => Some(Self::PauseTask),
            "resume_task" => Some(Self::ResumeTask),
            "record_acceptance" => Some(Self::RecordAcceptance),
            "export_artifact" => Some(Self::ExportArtifact),
            "reconcile_usage" => Some(Self::ReconcileUsage),
            "schedule_dag" => Some(Self::ScheduleDag),
            "rework_attribution" => Some(Self::ReworkAttribution),
            _ => None,
        }
    }

    /// Canonical snake_case command name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SubmitTask => "submit_task",
            Self::ReserveRequest => "reserve_request",
            Self::RecordIntent => "record_intent",
            Self::ReconcileIntent => "reconcile_intent",
            Self::StopExecution => "stop_execution",
            Self::PauseTask => "pause_task",
            Self::ResumeTask => "resume_task",
            Self::RecordAcceptance => "record_acceptance",
            Self::ExportArtifact => "export_artifact",
            Self::ReconcileUsage => "reconcile_usage",
            Self::ScheduleDag => "schedule_dag",
            Self::ReworkAttribution => "rework_attribution",
        }
    }
}

/// Full identity scope bound to a managed task execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ManagedScope {
    pub project_id: String,
    pub session_id: String,
    pub goal_id: String,
    pub run_id: String,
    pub task_id: String,
    pub attempt_id: String,
}

/// Explicit caller authorization grant; protocol envelopes never confer authority on their own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct CommandAuthorization {
    pub granted_project_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_goal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_attempt_id: Option<String>,
    pub allowed_commands: BTreeSet<ManagedCommandKind>,
    pub min_policy_version: u64,
    pub revoked: bool,
}

pub const ALLOWED_ENVELOPE_KINDS: &[&str] = &[
    "submit_task",
    "reserve_request",
    "record_intent",
    "reconcile_intent",
    "stop_execution",
    "pause_task",
    "resume_task",
    "record_acceptance",
    "export_artifact",
    "reconcile_usage",
    "schedule_dag",
    "rework_attribution",
];

pub const FORBIDDEN_PAYLOAD_FIELDS: &[&str] = &[
    "bypass_policy",
    "allow_paid_fallback",
    "skip_verification",
    "force_merge",
    "raw_api_key",
    "disable_sandbox",
    "arbitrary_file_path",
    "relax_delivered",
    "auto_merge",
    "elevate_cost_tier",
    "api_key",
    "access_token",
    "private_key",
    "disable_budget_check",
    "override_generation",
    "skip_post_merge_verify",
    "ignore_baseline_drift",
    "bypass_destination_policy",
];

const ALLOWED_TOP_LEVEL_FIELDS: &[&str] = &[
    "protocol_version",
    "project_id",
    "session_id",
    "goal_id",
    "task_id",
    "attempt_id",
    "command_id",
    "generation",
    "kind",
    "payload",
    "run_id",
    "policy_version",
    "contract_version",
    "request_id",
    "op_id",
    "reservation_id",
    "candidate_digest",
    "event_seq",
    "ts_ms",
    "content_refs",
];

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SynoeProtocolError {
    #[error("envelope payload too large: {byte_len} bytes > {max_bytes}")]
    PayloadTooLarge { byte_len: usize, max_bytes: usize },
    #[error("envelope is not valid UTF-8: {0}")]
    InvalidUtf8(String),
    #[error("envelope JSON is invalid: {0}")]
    InvalidJson(String),
    #[error("expected JSON object for {0}")]
    NotAnObject(&'static str),
    #[error("unknown top-level envelope field: {field}")]
    UnknownTopLevelField { field: String },
    #[error("missing required envelope field: {field}")]
    MissingField { field: &'static str },
    #[error("unsupported protocol_version: expected {expected}, got {actual}")]
    UnsupportedProtocolVersion { expected: u32, actual: u32 },
    #[error("invalid identifier for {field}: {reason}")]
    InvalidIdentifier { field: &'static str, reason: String },
    #[error("invalid generation {generation}: must be >= 1 and >= {min_generation}")]
    InvalidGeneration {
        generation: u64,
        min_generation: u64,
    },
    #[error("unknown envelope kind: {kind}")]
    UnknownKind { kind: String },
    #[error("forbidden high-risk payload field `{field}` at `{path}`")]
    ForbiddenPayloadField { path: String, field: String },
    #[error("invalid candidate_digest: must be 64 lowercase hex characters")]
    InvalidCandidateDigest,
    #[error("invalid content_ref[{index}]: {reason}")]
    InvalidContentRef { index: usize, reason: String },
    #[error("expired content_ref[{index}]: expires_at_ms={expires_at_ms} <= now_ms={now_ms}")]
    ExpiredContentRef {
        index: usize,
        expires_at_ms: u64,
        now_ms: u64,
    },
    #[error("content_ref[{index}] project_id mismatch: expected {expected}, got {actual}")]
    ContentRefProjectMismatch {
        index: usize,
        expected: String,
        actual: String,
    },
    #[error("command unauthorized: {reason}")]
    Unauthorized { reason: String },
    #[error("scope identity mismatch on {field}: expected {expected}, got {actual}")]
    ScopeIdentityMismatch {
        field: &'static str,
        expected: String,
        actual: String,
    },
    #[error("policy_version too low: actual={actual}, min_required={min_required}")]
    PolicyVersionTooLow { actual: u64, min_required: u64 },
    #[error("serialization error: {0}")]
    Serialization(String),
}

impl SynoeProtocolError {
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::PayloadTooLarge { .. } => "payload_too_large",
            Self::InvalidUtf8(_) => "invalid_utf8",
            Self::InvalidJson(_) => "invalid_json",
            Self::NotAnObject(_) => "not_an_object",
            Self::UnknownTopLevelField { .. } => "unknown_top_level_field",
            Self::MissingField { .. } => "missing_field",
            Self::UnsupportedProtocolVersion { .. } => "unsupported_protocol_version",
            Self::InvalidIdentifier { .. } => "invalid_identifier",
            Self::InvalidGeneration { .. } => "invalid_generation",
            Self::UnknownKind { .. } => "unknown_kind",
            Self::ForbiddenPayloadField { .. } => "forbidden_payload_field",
            Self::InvalidCandidateDigest => "invalid_candidate_digest",
            Self::InvalidContentRef { .. } => "invalid_content_ref",
            Self::ExpiredContentRef { .. } => "expired_content_ref",
            Self::ContentRefProjectMismatch { .. } => "content_ref_project_mismatch",
            Self::Unauthorized { .. } => "unauthorized",
            Self::ScopeIdentityMismatch { .. } => "scope_identity_mismatch",
            Self::PolicyVersionTooLow { .. } => "policy_version_too_low",
            Self::Serialization(_) => "serialization",
        }
    }
}

/// Returns true iff `s` is exactly 64 lowercase ASCII hexadecimal characters.
#[must_use]
pub fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn contains_path_pattern(s: &str) -> bool {
    let bytes = s.as_bytes();
    s.contains('/')
        || s.contains('\\')
        || s.contains("..")
        || s.starts_with('~')
        || (bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':')
}

fn check_id(field: &'static str, value: &str) -> Result<(), SynoeProtocolError> {
    validate_id(field, value).map_err(|e| SynoeProtocolError::InvalidIdentifier {
        field,
        reason: e.to_string(),
    })
}

/// Controlled content reference passed instead of inline large payloads (U03 / §14.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentRef {
    pub digest: String,
    pub byte_len: u64,
    pub project_id: String,
    pub purpose: String,
    pub expires_at_ms: u64,
}

impl ContentRef {
    pub fn validate(
        &self,
        index: usize,
        project: &str,
        now_ms: u64,
    ) -> Result<(), SynoeProtocolError> {
        let bad = |reason: String| SynoeProtocolError::InvalidContentRef { index, reason };
        if !is_valid_sha256_hex(&self.digest) {
            return Err(bad(
                "digest must be 64 lowercase hex chars and not a path".into()
            ));
        }
        if self.byte_len == 0 {
            return Err(bad("byte_len must be > 0".into()));
        }
        validate_id("content_ref.project_id", &self.project_id).map_err(|e| bad(e.to_string()))?;
        if self.project_id != project {
            return Err(SynoeProtocolError::ContentRefProjectMismatch {
                index,
                expected: project.to_string(),
                actual: self.project_id.clone(),
            });
        }
        validate_id("content_ref.purpose", &self.purpose).map_err(|e| bad(e.to_string()))?;
        if contains_path_pattern(&self.purpose) {
            return Err(bad("purpose must not contain filesystem path syntax".into()));
        }
        if self.expires_at_ms <= now_ms {
            return Err(SynoeProtocolError::ExpiredContentRef {
                index,
                expires_at_ms: self.expires_at_ms,
                now_ms,
            });
        }
        Ok(())
    }
}

/// Canonical cross-repo Synoe v1 envelope (`snake_case` JSON).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SynoeEnvelope {
    pub protocol_version: u32,
    pub project_id: String,
    pub session_id: String,
    pub goal_id: String,
    pub task_id: String,
    pub attempt_id: String,
    pub command_id: String,
    pub generation: u64,
    pub kind: String,
    pub payload: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub content_refs: Vec<ContentRef>,
}

fn scan_forbidden_payload_fields(value: &Value, path: &str) -> Result<(), SynoeProtocolError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if FORBIDDEN_PAYLOAD_FIELDS.contains(&key.to_ascii_lowercase().as_str()) {
                    return Err(SynoeProtocolError::ForbiddenPayloadField {
                        path: path.to_string(),
                        field: key.clone(),
                    });
                }
                scan_forbidden_payload_fields(child, &format!("{path}.{key}"))?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                scan_forbidden_payload_fields(item, &format!("{path}[{idx}]"))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate_top_level_object(obj: &Map<String, Value>) -> Result<(), SynoeProtocolError> {
    let allowed: BTreeSet<&str> = ALLOWED_TOP_LEVEL_FIELDS.iter().copied().collect();
    if let Some(unknown) = obj.keys().find(|k| !allowed.contains(k.as_str())) {
        return Err(SynoeProtocolError::UnknownTopLevelField {
            field: unknown.clone(),
        });
    }
    match obj.get("protocol_version") {
        None => {
            return Err(SynoeProtocolError::MissingField {
                field: "protocol_version",
            });
        }
        Some(Value::Number(n)) => {
            let actual = n
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| {
                    SynoeProtocolError::InvalidJson("protocol_version must be u32".into())
                })?;
            if actual != SYNOE_PROTOCOL_VERSION {
                return Err(SynoeProtocolError::UnsupportedProtocolVersion {
                    expected: SYNOE_PROTOCOL_VERSION,
                    actual,
                });
            }
        }
        Some(_) => {
            return Err(SynoeProtocolError::InvalidJson(
                "protocol_version must be integer".into(),
            ));
        }
    }
    match obj.get("payload") {
        None => Err(SynoeProtocolError::MissingField { field: "payload" }),
        Some(Value::Object(_)) => Ok(()),
        Some(_) => Err(SynoeProtocolError::NotAnObject("payload")),
    }
}

impl SynoeEnvelope {
    /// Parse raw UTF-8 JSON bytes and enforce schema, generation, payload, and content-ref rules.
    pub fn parse_and_validate(
        raw: &[u8],
        min_generation: u64,
        now_ms: u64,
        max_bytes: usize,
    ) -> Result<Self, SynoeProtocolError> {
        if raw.len() > max_bytes {
            return Err(SynoeProtocolError::PayloadTooLarge {
                byte_len: raw.len(),
                max_bytes,
            });
        }
        let text =
            std::str::from_utf8(raw).map_err(|e| SynoeProtocolError::InvalidUtf8(e.to_string()))?;
        let value: Value = serde_json::from_str(text)
            .map_err(|e| SynoeProtocolError::InvalidJson(e.to_string()))?;
        let obj = value
            .as_object()
            .ok_or(SynoeProtocolError::NotAnObject("envelope"))?;
        validate_top_level_object(obj)?;
        let env: Self = serde_json::from_value(value)
            .map_err(|e| SynoeProtocolError::InvalidJson(e.to_string()))?;
        env.validate(min_generation, now_ms)?;
        Ok(env)
    }

    pub fn validate(&self, min_generation: u64, now_ms: u64) -> Result<(), SynoeProtocolError> {
        if self.protocol_version != SYNOE_PROTOCOL_VERSION {
            return Err(SynoeProtocolError::UnsupportedProtocolVersion {
                expected: SYNOE_PROTOCOL_VERSION,
                actual: self.protocol_version,
            });
        }
        for (field, val) in [
            ("project_id", &self.project_id),
            ("session_id", &self.session_id),
            ("goal_id", &self.goal_id),
            ("task_id", &self.task_id),
            ("attempt_id", &self.attempt_id),
            ("command_id", &self.command_id),
        ] {
            check_id(field, val)?;
        }
        let floor = min_generation.max(1);
        if self.generation == 0 || self.generation < floor {
            return Err(SynoeProtocolError::InvalidGeneration {
                generation: self.generation,
                min_generation: floor,
            });
        }
        if ManagedCommandKind::parse_kind(&self.kind).is_none() {
            return Err(SynoeProtocolError::UnknownKind {
                kind: self.kind.clone(),
            });
        }
        for (field, opt) in [
            ("run_id", &self.run_id),
            ("contract_version", &self.contract_version),
            ("request_id", &self.request_id),
            ("op_id", &self.op_id),
            ("reservation_id", &self.reservation_id),
        ] {
            if let Some(val) = opt {
                check_id(field, val)?;
            }
        }
        if self
            .candidate_digest
            .as_deref()
            .is_some_and(|d| !is_valid_sha256_hex(d))
        {
            return Err(SynoeProtocolError::InvalidCandidateDigest);
        }
        scan_forbidden_payload_fields(&Value::Object(self.payload.clone()), "payload")?;
        for (idx, cref) in self.content_refs.iter().enumerate() {
            cref.validate(idx, &self.project_id, now_ms)?;
        }
        Ok(())
    }

    pub fn canonical_command_kind(&self) -> Result<ManagedCommandKind, SynoeProtocolError> {
        ManagedCommandKind::parse_kind(&self.kind).ok_or_else(|| SynoeProtocolError::UnknownKind {
            kind: self.kind.clone(),
        })
    }

    pub fn canonical_kind(&self) -> Result<&'static str, SynoeProtocolError> {
        self.canonical_command_kind()
            .map(ManagedCommandKind::as_str)
    }

    #[must_use]
    pub fn is_stop_command(&self) -> bool {
        ManagedCommandKind::parse_kind(&self.kind) == Some(ManagedCommandKind::StopExecution)
    }

    pub fn to_checked_bytes(&self, max_bytes: usize) -> Result<Vec<u8>, SynoeProtocolError> {
        let bytes = serde_json::to_vec(self)
            .map_err(|e| SynoeProtocolError::Serialization(e.to_string()))?;
        if bytes.len() > max_bytes {
            return Err(SynoeProtocolError::PayloadTooLarge {
                byte_len: bytes.len(),
                max_bytes,
            });
        }
        Ok(bytes)
    }
}

fn check_scope_field(
    field: &'static str,
    expected: &str,
    actual: &str,
) -> Result<(), SynoeProtocolError> {
    if actual != expected {
        return Err(SynoeProtocolError::ScopeIdentityMismatch {
            field,
            expected: expected.to_string(),
            actual: actual.to_string(),
        });
    }
    Ok(())
}

/// Authorize a validated envelope against an explicit grant and optional expected task scope.
///
/// Protocol envelopes never self-authorize: revoked grants, missing commands, identity mismatches,
/// and insufficient policy versions are always rejected.
pub fn authorize_envelope(
    env: &SynoeEnvelope,
    expected_scope: Option<&ManagedScope>,
    auth: &CommandAuthorization,
) -> Result<ManagedCommandKind, SynoeProtocolError> {
    if auth.revoked {
        return Err(SynoeProtocolError::Unauthorized {
            reason: "authorization has been revoked".into(),
        });
    }
    let kind = env.canonical_command_kind()?;
    if !auth.allowed_commands.contains(&kind) {
        return Err(SynoeProtocolError::Unauthorized {
            reason: format!("command `{}` not granted", kind.as_str()),
        });
    }
    check_scope_field("project_id", &auth.granted_project_id, &env.project_id)?;
    let env_run = env.run_id.as_deref().unwrap_or("");
    for (field, granted, actual) in [
        (
            "session_id",
            &auth.granted_session_id,
            env.session_id.as_str(),
        ),
        ("goal_id", &auth.granted_goal_id, env.goal_id.as_str()),
        ("run_id", &auth.granted_run_id, env_run),
        ("task_id", &auth.granted_task_id, env.task_id.as_str()),
        (
            "attempt_id",
            &auth.granted_attempt_id,
            env.attempt_id.as_str(),
        ),
    ] {
        if let Some(exp) = granted {
            check_scope_field(field, exp, actual)?;
        }
    }
    if let Some(scope) = expected_scope {
        for (field, exp, act) in [
            (
                "project_id",
                scope.project_id.as_str(),
                env.project_id.as_str(),
            ),
            (
                "session_id",
                scope.session_id.as_str(),
                env.session_id.as_str(),
            ),
            ("goal_id", scope.goal_id.as_str(), env.goal_id.as_str()),
            ("run_id", scope.run_id.as_str(), env_run),
            ("task_id", scope.task_id.as_str(), env.task_id.as_str()),
            (
                "attempt_id",
                scope.attempt_id.as_str(),
                env.attempt_id.as_str(),
            ),
        ] {
            check_scope_field(field, exp, act)?;
        }
    }
    if auth.min_policy_version > 0 {
        let actual = env.policy_version.unwrap_or(0);
        if actual < auth.min_policy_version {
            return Err(SynoeProtocolError::PolicyVersionTooLow {
                actual,
                min_required: auth.min_policy_version,
            });
        }
    }
    Ok(kind)
}

/// Four execution paths defined by V1.1.2 §10.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionPath {
    InstantChat,
    LightweightDev,
    CollaborativeDev,
    LongRunningAutonomous,
}

/// Deterministic escalation trigger observed before writing (§10.6 / L02).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EscalationTrigger {
    SharedInterface,
    PermissionChange,
    CredentialAccess,
    DependencyChange,
    BuildConfigChange,
    DatabaseMigration,
    BaselineTestChange,
    ParallelWriter,
    AmbiguousScope,
    UnattendedExecution,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct RouteInput {
    pub is_read_only: bool,
    pub user_present: bool,
    pub reversible: bool,
    pub explicit_target: bool,
    pub requires_unattended: bool,
    pub multi_module: bool,
    pub touches_shared_interface: bool,
    pub touches_permission: bool,
    pub touches_credentials: bool,
    pub touches_dependencies: bool,
    pub touches_build_config: bool,
    pub touches_db_migration: bool,
    pub touches_baseline_tests: bool,
    pub has_parallel_writer: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct RouteDecision {
    pub path: ExecutionPath,
    pub stop_before_write: bool,
    pub triggers: Vec<EscalationTrigger>,
    pub extra_model_calls: u32,
}

/// Pure deterministic local path classifier with zero extra model calls (L01 / L02).
#[must_use]
pub fn classify_execution_path(input: &RouteInput) -> RouteDecision {
    let mut triggers: Vec<EscalationTrigger> = [
        (
            input.touches_shared_interface,
            EscalationTrigger::SharedInterface,
        ),
        (
            input.touches_permission,
            EscalationTrigger::PermissionChange,
        ),
        (
            input.touches_credentials,
            EscalationTrigger::CredentialAccess,
        ),
        (
            input.touches_dependencies,
            EscalationTrigger::DependencyChange,
        ),
        (
            input.touches_build_config,
            EscalationTrigger::BuildConfigChange,
        ),
        (
            input.touches_db_migration,
            EscalationTrigger::DatabaseMigration,
        ),
        (
            input.touches_baseline_tests,
            EscalationTrigger::BaselineTestChange,
        ),
        (input.has_parallel_writer, EscalationTrigger::ParallelWriter),
    ]
    .into_iter()
    .filter_map(|(on, t)| on.then_some(t))
    .collect();
    let has_structural = !triggers.is_empty();

    if input.requires_unattended {
        triggers.push(EscalationTrigger::UnattendedExecution);
        return RouteDecision {
            path: ExecutionPath::LongRunningAutonomous,
            stop_before_write: has_structural
                || (!input.is_read_only && (!input.explicit_target || !input.reversible)),
            triggers,
            extra_model_calls: 0,
        };
    }
    if input.is_read_only {
        let path = if input.multi_module {
            ExecutionPath::CollaborativeDev
        } else {
            ExecutionPath::InstantChat
        };
        return RouteDecision {
            path,
            stop_before_write: false,
            triggers,
            extra_model_calls: 0,
        };
    }
    if !input.explicit_target {
        triggers.push(EscalationTrigger::AmbiguousScope);
    }
    if !input.user_present {
        triggers.push(EscalationTrigger::UnattendedExecution);
        return RouteDecision {
            path: ExecutionPath::LongRunningAutonomous,
            stop_before_write: true,
            triggers,
            extra_model_calls: 0,
        };
    }
    let needs_stop = has_structural || !input.explicit_target || !input.reversible;
    let path = if needs_stop || input.multi_module {
        ExecutionPath::CollaborativeDev
    } else {
        ExecutionPath::LightweightDev
    };
    RouteDecision {
        path,
        stop_before_write: needs_stop,
        triggers,
        extra_model_calls: 0,
    }
}

/// Interactive edit outcome isolated from delivery milestones (L03 / §12.5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InteractiveEditResult {
    PatchPresented {
        baseline_digest: String,
        patch_digest: String,
        written: bool,
    },
    EditApplied {
        op_id: String,
        policy_version: u64,
        digest_before: String,
        digest_after: String,
        diff_digest: String,
    },
    EditConflict {
        expected_digest: String,
        actual_digest: String,
        affected_path: String,
        stopped_at: String,
    },
}

impl InteractiveEditResult {
    #[must_use]
    pub const fn advances_milestones(&self) -> bool {
        false
    }
    #[must_use]
    pub const fn advances_delivery(&self) -> bool {
        false
    }
}
