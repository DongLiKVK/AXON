use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axon_bench::{RunOutcome, validate_relative_path};
use axon_core::{DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus, sha256_hex};
use axon_provider::{
    LegacyAxonAdapter, Provider, ProviderError, ProviderRequest, ProviderResponse,
    ProviderSourceKind, StreamEvent, UsageReport,
};
use axon_store::ReplayVerification;
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

use super::settlement_preflight::CostProvenanceMode;
use crate::git_ops::GitOpError;

pub(super) const DEFAULT_BUDGET_UNIT: &str = "offline_logical_units";
const DEFAULT_INITIAL_BUDGET: u64 = 100;
const DEFAULT_RESERVE_PER_ATTEMPT: u64 = 30;
const DEFAULT_MAX_ATTEMPTS: u32 = 3;
const DEFAULT_MODEL: &str = "mock-scripted";
pub(super) const MAX_CONSECUTIVE_SAME_SIGNATURE: u32 = 3;

fn default_schema_version() -> u32 {
    1
}
fn default_budget_unit() -> String {
    DEFAULT_BUDGET_UNIT.to_string()
}
fn default_initial_budget() -> u64 {
    DEFAULT_INITIAL_BUDGET
}
fn default_reserve_per_attempt() -> u64 {
    DEFAULT_RESERVE_PER_ATTEMPT
}
fn default_max_attempts() -> u32 {
    DEFAULT_MAX_ATTEMPTS
}
fn default_model() -> String {
    DEFAULT_MODEL.to_string()
}
fn default_mock_source() -> ProviderSourceKind {
    ProviderSourceKind::Mock
}

#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("invalid task spec: {0}")]
    InvalidTaskSpec(String),

    #[error("invalid provider spec or URL: {0}")]
    InvalidProvider(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("store error: {0}")]
    Store(#[from] axon_store::StoreError),

    #[error("git error: {0}")]
    Git(#[from] GitOpError),
}

/// Strict task specification loaded from `--task <file>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskSpec {
    #[serde(default)]
    pub minimum_security: axon_security::Level,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub task_id: String,
    pub title: String,
    pub prompt: String,
    pub test_files: Vec<String>,
    #[serde(default)]
    pub verifier: crate::verifier::Verifier,
    #[serde(default)]
    pub allow_files: Option<Vec<String>>,
    #[serde(default = "default_budget_unit")]
    pub budget_unit: String,
    #[serde(default = "default_initial_budget")]
    pub initial_budget: u64,
    #[serde(default = "default_reserve_per_attempt")]
    pub reserve_per_attempt: u64,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    #[serde(default)]
    pub min_tests_run: Option<u32>,
    #[serde(default = "default_model")]
    pub model: String,
}

impl TaskSpec {
    /// Validate schema version, identifiers, and safe non-overlapping paths.
    pub fn validate(&self) -> Result<(BTreeSet<String>, Option<BTreeSet<String>>), PipelineError> {
        if self.schema_version != 1 {
            return Err(PipelineError::InvalidTaskSpec(format!(
                "unsupported schemaVersion {}, expected 1",
                self.schema_version
            )));
        }
        if self.task_id.trim().is_empty() || self.task_id.trim() != self.task_id {
            return Err(PipelineError::InvalidTaskSpec(
                "taskId must be non-empty without edge whitespace".into(),
            ));
        }
        if self.title.trim().is_empty() {
            return Err(PipelineError::InvalidTaskSpec(
                "title must not be empty".into(),
            ));
        }
        if self.prompt.trim().is_empty() {
            return Err(PipelineError::InvalidTaskSpec(
                "prompt must not be empty".into(),
            ));
        }
        if self.test_files.is_empty() {
            return Err(PipelineError::InvalidTaskSpec(
                "testFiles must not be empty".into(),
            ));
        }
        if self.max_attempts == 0 {
            return Err(PipelineError::InvalidTaskSpec(
                "maxAttempts must be >= 1".into(),
            ));
        }
        if self.min_tests_run == Some(0) {
            return Err(PipelineError::InvalidTaskSpec(
                "minTestsRun, when specified, must be >= 1".into(),
            ));
        }
        if self.reserve_per_attempt == 0 {
            return Err(PipelineError::InvalidTaskSpec(
                "reservePerAttempt must be >= 1".into(),
            ));
        }
        if self.budget_unit.trim().is_empty() {
            return Err(PipelineError::InvalidTaskSpec(
                "budgetUnit must not be empty".into(),
            ));
        }

        let mut test_ci = BTreeSet::new();
        for tf in &self.test_files {
            validate_relative_path(tf).map_err(|r| {
                PipelineError::InvalidTaskSpec(format!("invalid test file `{tf}`: {r}"))
            })?;
            let norm = norm_ci(tf);
            if !test_ci.insert(norm) {
                return Err(PipelineError::InvalidTaskSpec(format!(
                    "duplicate test file `{tf}` (case-insensitive)"
                )));
            }
        }

        let allow_ci = if let Some(allowed) = &self.allow_files {
            if allowed.is_empty() {
                return Err(PipelineError::InvalidTaskSpec(
                    "allowFiles, when specified, must not be empty".into(),
                ));
            }
            let mut set = BTreeSet::new();
            for af in allowed {
                validate_relative_path(af).map_err(|r| {
                    PipelineError::InvalidTaskSpec(format!("invalid allowFiles entry `{af}`: {r}"))
                })?;
                let norm = norm_ci(af);
                if test_ci.contains(&norm) {
                    return Err(PipelineError::InvalidTaskSpec(format!(
                        "allowFiles entry `{af}` overlaps read-only test file"
                    )));
                }
                if !set.insert(norm) {
                    return Err(PipelineError::InvalidTaskSpec(format!(
                        "duplicate allowFiles entry `{af}` (case-insensitive)"
                    )));
                }
            }
            Some(set)
        } else {
            None
        };

        self.verifier
            .validate(&self.test_files, self.allow_files.as_deref())?;
        Ok((test_ci, allow_ci))
    }
}

/// Ordered list of file edits rejecting duplicate exact or case-insensitive keys during JSON parse.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StrictEditList(pub Vec<(String, String)>);

impl Serialize for StrictEditList {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = BTreeMap::new();
        for (k, v) in &self.0 {
            map.insert(k.clone(), v.clone());
        }
        map.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for StrictEditList {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EditVisitor;
        impl<'de> Visitor<'de> for EditVisitor {
            type Value = StrictEditList;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object mapping relative file paths to string contents")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let mut entries = Vec::new();
                let mut seen_exact = BTreeSet::new();
                let mut seen_ci = BTreeSet::new();
                while let Some((k, v)) = access.next_entry::<String, String>()? {
                    if !seen_exact.insert(k.clone()) {
                        return Err(serde::de::Error::custom(format!(
                            "duplicate edit path `{k}`"
                        )));
                    }
                    let ci = norm_ci(&k);
                    if !seen_ci.insert(ci) {
                        return Err(serde::de::Error::custom(format!(
                            "case-insensitive duplicate edit path `{k}`"
                        )));
                    }
                    entries.push((k, v));
                }
                Ok(StrictEditList(entries))
            }
        }
        deserializer.deserialize_map(EditVisitor)
    }
}

/// Single scripted candidate response returned by [`ScriptedMockProvider`] or a loopback mock server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidatePayload {
    pub edits: StrictEditList,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub actual_cost: Option<u64>,
    #[serde(default)]
    pub mark_unknown: bool,
    #[serde(default)]
    pub unknown_reason: Option<String>,
}

/// Scripted offline provider file loaded via `--provider-script <file>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptedProviderSpec {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default = "default_mock_source")]
    pub source_kind: ProviderSourceKind,
    pub attempts: Vec<CandidatePayload>,
}

/// Deterministic mock provider returning scripted candidate JSON payloads sequentially.
#[derive(Debug)]
pub struct ScriptedMockProvider {
    spec: ScriptedProviderSpec,
    cursor: AtomicUsize,
}

impl ScriptedMockProvider {
    pub fn new(spec: ScriptedProviderSpec) -> Result<Self, PipelineError> {
        if spec.schema_version != 1 {
            return Err(PipelineError::InvalidProvider(format!(
                "unsupported provider script schemaVersion {}, expected 1",
                spec.schema_version
            )));
        }
        if spec.source_kind != ProviderSourceKind::Mock {
            return Err(PipelineError::InvalidProvider(
                "scripted provider must declare sourceKind=\"mock\"".into(),
            ));
        }
        if spec.attempts.is_empty() {
            return Err(PipelineError::InvalidProvider(
                "provider script attempts must not be empty".into(),
            ));
        }
        Ok(Self {
            spec,
            cursor: AtomicUsize::new(0),
        })
    }
}

impl Provider for ScriptedMockProvider {
    fn name(&self) -> &str {
        "scripted-mock-provider"
    }

    fn source_kind(&self) -> ProviderSourceKind {
        ProviderSourceKind::Mock
    }

    fn invoke(
        &self,
        req: &ProviderRequest,
        cancel: &AtomicBool,
        on_event: &mut dyn FnMut(&StreamEvent),
    ) -> Result<ProviderResponse, ProviderError> {
        if cancel.load(Ordering::Acquire) {
            return Err(ProviderError::Cancelled);
        }
        let idx = self.cursor.fetch_add(1, Ordering::AcqRel);
        let payload = self.spec.attempts.get(idx).ok_or_else(|| {
            ProviderError::ProtocolError(format!("scripted mock exhausted at attempt {}", idx + 1))
        })?;
        let text = serde_json::to_string(payload)
            .map_err(|e| ProviderError::ProtocolError(e.to_string()))?;
        let ev = StreamEvent::Delta {
            chunk_id: Some(format!("mock-{idx}")),
            text: text.clone(),
        };
        let done = StreamEvent::Done {
            finish_reason: "stop".into(),
        };
        on_event(&ev);
        on_event(&done);
        Ok(ProviderResponse {
            request_id: req.request_id.clone(),
            response_id: format!("resp-mock-{}", idx + 1),
            model: req.model.clone(),
            source_kind: ProviderSourceKind::Mock,
            text,
            finish_reason: "stop".into(),
            usage: UsageReport::unknown("offline scripted mock provider"),
            latency_ms: 0,
            deduplicated_chunks: 0,
            stream_events: vec![ev, done],
        })
    }
}

/// Source selection for [`run_task_pipeline`].
#[derive(Debug, Clone)]
pub enum PipelineProviderSource {
    ScriptPath(PathBuf),
    LoopbackUrl(String),
}

/// Options controlling [`run_task_pipeline`].
#[derive(Debug, Clone)]
pub struct PipelineOptions {
    pub task_path: PathBuf,
    pub repo_dir: PathBuf,
    pub db_path: PathBuf,
    pub provider: PipelineProviderSource,
    pub idempotency_prefix: Option<String>,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineAttemptReport {
    pub attempt_id: String,
    pub attempt_number: u32,
    pub branch: String,
    pub source_kind: ProviderSourceKind,
    pub reserved: u64,
    pub settled: Option<u64>,
    pub held_unknown: Option<u64>,
    pub edited_files: Vec<String>,
    pub execution_status: ExecutionStatus,
    pub verification_status: VerificationStatus,
    pub verification: Option<RunOutcome>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineMergeReport {
    pub status: MergeStatus,
    pub baseline_commit: String,
    pub observed_head: Option<String>,
    pub merged_commit: Option<String>,
    pub rolled_back: bool,
    pub patch_path: Option<String>,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineSettlementReport {
    pub unit: String,
    pub is_real_currency: bool,
    pub initial: u64,
    pub available: u64,
    pub reserved: u64,
    pub settled: u64,
    pub unknown_held: u64,
    pub unknown_pending_count: u64,
    pub cost_known: bool,
}

/// Versioned JSON report emitted by `axon run --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineReport {
    pub schema_version: u32,
    pub ok: bool,
    pub replayed_idempotently: bool,
    #[serde(rename = "runId")]
    pub run_id: String,
    pub task_id: String,
    pub task_spec_hash: String,
    pub repo: String,
    pub db: String,
    pub provider_script_hash: Option<String>,
    pub provider_source_kind: ProviderSourceKind,
    pub worktree: String,
    pub attempts: Vec<PipelineAttemptReport>,
    pub verification: Option<RunOutcome>,
    pub merge: PipelineMergeReport,
    pub post_merge_verify: Option<RunOutcome>,
    pub settlement: PipelineSettlementReport,
    pub replay: Option<ReplayVerification>,
    pub delivery_status: DeliveryStatus,
    pub errors: Vec<String>,
    pub artifacts: Vec<String>,
}

pub(crate) fn wall_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub(super) fn norm_ci(raw: &str) -> String {
    raw.replace('\\', "/").to_ascii_lowercase()
}

fn validate_loopback_url(url: &str) -> Result<(), PipelineError> {
    let lower = url.to_ascii_lowercase();
    let ok = lower.starts_with("http://127.0.0.1:")
        || lower == "http://127.0.0.1"
        || lower.starts_with("http://127.0.0.1/")
        || lower.starts_with("http://localhost:")
        || lower == "http://localhost"
        || lower.starts_with("http://localhost/")
        || lower.starts_with("http://[::1]:")
        || lower == "http://[::1]"
        || lower.starts_with("http://[::1]/");
    if !ok {
        return Err(PipelineError::InvalidProvider(format!(
            "provider URL `{url}` must target loopback HTTP (127.0.0.1 / localhost / [::1]) in offline pipeline"
        )));
    }
    Ok(())
}

pub(super) struct InitializedPipelineProvider {
    pub(super) provider: Box<dyn Provider>,
    pub(super) script_hash: Option<String>,
    pub(super) source_kind: ProviderSourceKind,
    pub(super) cost_mode: CostProvenanceMode,
}

pub(super) fn init_pipeline_provider(
    source: &PipelineProviderSource,
) -> Result<InitializedPipelineProvider, PipelineError> {
    match source {
        PipelineProviderSource::ScriptPath(path) => {
            let bytes = fs::read(path)?;
            let script_hash = sha256_hex(&bytes);
            let spec: ScriptedProviderSpec = serde_json::from_slice(&bytes)?;
            let p = ScriptedMockProvider::new(spec)?;
            Ok(InitializedPipelineProvider {
                provider: Box::new(p),
                script_hash: Some(script_hash),
                source_kind: ProviderSourceKind::Mock,
                cost_mode: CostProvenanceMode::LocalScriptFixture,
            })
        }
        PipelineProviderSource::LoopbackUrl(url) => {
            validate_loopback_url(url)?;
            let p = LegacyAxonAdapter::new_mock_protocol_client(url.clone());
            Ok(InitializedPipelineProvider {
                provider: Box::new(p),
                script_hash: None,
                source_kind: ProviderSourceKind::Mock,
                cost_mode: CostProvenanceMode::UpstreamUsageOnly,
            })
        }
    }
}
