//! Complete offline task execution pipeline (`axon run`).
//!
//! Wires `axon-provider` (scripted mock or loopback HTTP mock protocol) -> isolated Git worktree ->
//! validated file edits -> Node or Cargo verification -> `axon-core`/`axon-store` events &
//! budget ledger -> baseline-drift check -> CAS merge -> post-merge verification (or
//! non-destructive rollback) -> WAL checkpoint -> strict read-only replay verification.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axon_bench::{BenchConfig, RunOutcome, run_task_variant, validate_relative_path};
use axon_core::budget::{SettlementHold, decide_settlement};
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
    sha256_hex,
};
use axon_provider::{
    CostVisibility, LegacyAxonAdapter, Provider, ProviderError, ProviderRequest, ProviderResponse,
    ProviderSourceKind, StreamEvent, UsageReport,
};
use axon_store::{
    NewNegativeResult, QueueStatus, ReplayVerification, SqliteStore, StageTimings,
    StoredDispatchFinish, StoredDispatchStart, StoredDispatchVerification, StoredNegativeResult,
    VerificationOutcome,
};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

use crate::git_ops::{
    GitOpError, MergeOutcome, WorktreeGuard, capture_workspace_identity, commit_all,
    compute_repo_fingerprint, create_owned_worktree, is_dirty_tracked,
    merge_branch_safely_with_identity, merge_receipt_path, preserve_patch,
    rollback_merge_with_identity,
};

const DEFAULT_BUDGET_UNIT: &str = "offline_logical_units";
const DEFAULT_INITIAL_BUDGET: u64 = 100;
const DEFAULT_RESERVE_PER_ATTEMPT: u64 = 30;
const DEFAULT_MAX_ATTEMPTS: u32 = 3;
const DEFAULT_MODEL: &str = "mock-scripted";
const MAX_CONSECUTIVE_SAME_SIGNATURE: u32 = 3;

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

fn norm_ci(raw: &str) -> String {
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

struct InitializedPipelineProvider {
    provider: Box<dyn Provider>,
    script_hash: Option<String>,
    source_kind: ProviderSourceKind,
    cost_mode: CostProvenanceMode,
}

fn init_pipeline_provider(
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

/// Execute the full offline task execution pipeline against `opts`.
pub fn run_task_pipeline(opts: &PipelineOptions) -> Result<PipelineReport, PipelineError> {
    run_task_pipeline_with_hook(opts, None)
}

/// Execute the full offline task execution pipeline with an optional hook invoked immediately
/// before baseline check and CAS merge (used by deterministic drift tests).
pub fn run_task_pipeline_with_hook(
    opts: &PipelineOptions,
    pre_merge_hook: Option<&dyn Fn(&Path)>,
) -> Result<PipelineReport, PipelineError> {
    let task_bytes = fs::read(&opts.task_path)?;
    let task_spec_hash = sha256_hex(&task_bytes);
    let task: TaskSpec = serde_json::from_slice(&task_bytes)?;
    let (test_ci, allow_ci) = task.validate()?;
    task.verifier.check_security(task.minimum_security)?;

    let InitializedPipelineProvider {
        provider: provider_box,
        script_hash: provider_script_hash,
        source_kind,
        cost_mode,
    } = init_pipeline_provider(&opts.provider)?;

    let baseline_ws = capture_workspace_identity(&opts.repo_dir)?;
    let baseline_commit = baseline_ws.head.commit().to_string();
    let repo_fp = compute_repo_fingerprint(&opts.repo_dir, &baseline_ws)?;
    let run_id = match &opts.idempotency_prefix {
        Some(prefix) if !prefix.trim().is_empty() => {
            format!("run_{}", &sha256_hex(prefix.as_bytes())[..24])
        }
        _ => format!("run_{}", Uuid::new_v4().simple()),
    };
    let idem_key = |suffix: &str| -> Option<String> {
        opts.idempotency_prefix
            .as_deref()
            .filter(|p| !p.trim().is_empty())
            .map(|p| format!("{p}:{suffix}"))
    };
    let create_title = format!(
        "{} [spec:{} repo:{}]",
        task.title,
        &task_spec_hash[..16.min(task_spec_hash.len())],
        &repo_fp[..16.min(repo_fp.len())]
    );

    let mut store = SqliteStore::open(&opts.db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 100;
        ts
    };

    let init_out = store.execute_command(
        &run_id,
        idem_key("init-run").as_deref(),
        next_ts(),
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: task.budget_unit.clone(),
                is_real_currency: false,
                initial: task.initial_budget,
            }],
        },
    )?;

    let create_out = store.execute_command(
        &run_id,
        idem_key("create-task").as_deref(),
        next_ts(),
        Command::CreateTask {
            task_id: task.task_id.clone(),
            title: create_title,
        },
    )?;

    // If both init-run and create-task replayed idempotently with identical spec hash,
    // verify strictly read-only and return the existing run state without re-dispatching.
    if init_out.replayed_idempotently && create_out.replayed_idempotently {
        store.checkpoint_wal()?;
        let replay = SqliteStore::open_read_only(&opts.db_path)?.replay_verify(&run_id)?;
        let st = &create_out.state;
        let t = &st.tasks[&task.task_id];
        let acct = &st.budgets[&task.budget_unit];
        return Ok(PipelineReport {
            schema_version: 1,
            ok: replay.ok
                && t.four_state.delivery_status == DeliveryStatus::Delivered
                && acct.unknown_pending_count == 0,
            replayed_idempotently: true,
            run_id,
            task_id: task.task_id,
            task_spec_hash,
            repo: opts.repo_dir.display().to_string(),
            db: opts.db_path.display().to_string(),
            provider_script_hash,
            provider_source_kind: source_kind,
            worktree: String::new(),
            attempts: Vec::new(),
            verification: None,
            merge: PipelineMergeReport {
                status: t.four_state.merge_status,
                baseline_commit: t.baseline_commit.clone().unwrap_or(baseline_commit),
                observed_head: None,
                merged_commit: t.merged_commit.clone(),
                rolled_back: t.four_state.merge_status == MergeStatus::RolledBack,
                patch_path: t.patch_path.clone(),
                diagnostic: t.last_diagnostic.clone(),
            },
            post_merge_verify: None,
            settlement: PipelineSettlementReport {
                unit: acct.unit.clone(),
                is_real_currency: acct.is_real_currency,
                initial: acct.initial,
                available: acct.available,
                reserved: acct.reserved,
                settled: acct.settled,
                unknown_held: acct.unknown_held,
                unknown_pending_count: acct.unknown_pending_count,
                cost_known: false,
            },
            replay: Some(replay),
            delivery_status: t.four_state.delivery_status,
            errors: Vec::new(),
            artifacts: Vec::new(),
        });
    }

    let artifacts_dir = opts
        .db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let sandbox = TempDir::new()?;
    let bench_cfg = BenchConfig {
        timeout_ms: opts.timeout_ms.max(50),
        concurrency: 1,
        ..BenchConfig::default()
    };

    let mut attempt_reports = Vec::new();
    let mut errors = Vec::new();
    let mut artifacts = Vec::new();
    let mut last_verification: Option<RunOutcome> = None;
    let mut post_merge_verify: Option<RunOutcome> = None;
    let mut last_worktree = String::new();
    let mut merge_report = PipelineMergeReport {
        status: MergeStatus::Pending,
        baseline_commit: baseline_commit.clone(),
        observed_head: None,
        merged_commit: None,
        rolled_back: false,
        patch_path: None,
        diagnostic: None,
    };
    let mut current_state = create_out.state;
    let init_payload = serde_json::json!({
        "repoDir": opts.repo_dir.display().to_string(),
        "runId": run_id,
        "taskId": task.task_id,
        "pid": std::process::id(),
    })
    .to_string();
    store.enqueue_task(
        &run_id,
        &task.task_id,
        0,
        task.max_attempts.max(1),
        Some(&init_payload),
        wall_now_ms(),
    )?;
    let lease_ttl_ms = opts.timeout_ms.max(15_000).saturating_add(60_000);
    let worker_id = format!("run-pid-{}", std::process::id());
    let run_short: String = run_id.chars().take(12).collect();
    let task_profile_key = task_profile_key_for_verifier(task.verifier);
    let mut expected_min_tests: Option<u32> = task.min_tests_run;
    let mut failed_patches: BTreeMap<String, String> = BTreeMap::new();
    let mut last_failure_signature: Option<String> = None;
    let mut consecutive_same_signature: u32 = 0;

    for attempt_num in 1..=task.max_attempts {
        let acct = &current_state.budgets[&task.budget_unit];
        if acct.available < task.reserve_per_attempt {
            errors.push(format!(
                "insufficient budget before attempt {attempt_num}: available={}, needed={}",
                acct.available, task.reserve_per_attempt
            ));
            break;
        }

        let res_id = format!("res-{attempt_num}");
        let att_id = format!("att-{attempt_num}");
        let branch = format!("axon/{run_short}/{att_id}");

        let mut lease = store
            .claim_next_task(&run_id, &worker_id, wall_now_ms(), lease_ttl_ms, 1)?
            .ok_or_else(|| {
                PipelineError::InvalidTaskSpec(format!(
                    "scheduler failed to lease task `{}` for attempt {attempt_num}",
                    task.task_id
                ))
            })?;

        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("reserve-{attempt_num}")).as_deref(),
            next_ts(),
            Command::ReserveBudget {
                reservation_id: res_id.clone(),
                task_id: task.task_id.clone(),
                unit: task.budget_unit.clone(),
                amount: task.reserve_per_attempt,
            },
        )?;
        let dispatch_out = store.execute_command(
            &run_id,
            idem_key(&format!("dispatch-{attempt_num}")).as_deref(),
            next_ts(),
            Command::DispatchAttempt {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                reservation_id: res_id.clone(),
                baseline_commit: baseline_commit.clone(),
            },
        )?;
        current_state = dispatch_out.state;

        let wt_dir = sandbox.path().join(format!("wt-{attempt_num}"));
        last_worktree = wt_dir.display().to_string();
        let wt_record = match create_owned_worktree(
            &opts.repo_dir,
            &wt_dir,
            &branch,
            &baseline_commit,
            &run_id,
            &task.task_id,
            &att_id,
            wall_now_ms(),
        ) {
            Ok(rec) => rec,
            Err(err) => {
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::Failed,
                    Some(&err.to_string()),
                    wall_now_ms(),
                );
                return Err(PipelineError::Git(err));
            }
        };
        let wt_guard = WorktreeGuard::new_owned(&opts.repo_dir, wt_record.clone());
        let attempt_payload = serde_json::json!({
            "repoDir": opts.repo_dir.display().to_string(),
            "worktreePath": wt_record.worktree_root.display().to_string(),
            "branch": branch,
            "attemptId": att_id,
            "reservationId": res_id,
            "pid": std::process::id(),
            "worktreeInstance": wt_record,
            "worktreeCleanup": serde_json::Value::Null,
        });
        store.merge_queue_payload_json(&run_id, &task.task_id, &attempt_payload, wall_now_ms())?;
        lease = store.mark_lease_dispatched(&lease, Some(&res_id), wall_now_ms())?;

        let req_id = format!("{run_id}-{att_id}");
        let slot_id = provider_box.name();
        let attempt_t0_ms = wall_now_ms();
        let mut dispatch_started = false;
        let cancel = AtomicBool::new(false);
        let req = ProviderRequest {
            request_id: req_id.clone(),
            idempotency_key: idem_key(&format!("provider-{attempt_num}")),
            model: task.model.clone(),
            messages: vec![axon_provider::ChatMessage {
                role: "user".into(),
                content: task.prompt.clone(),
            }],
            stream: false,
            max_tokens: None,
            timeout_ms: opts.timeout_ms.max(50),
            max_cost_tier: "free_pool".into(),
        };

        if !store.has_dispatch_request(&req_id)? {
            store.record_dispatch_start(&StoredDispatchStart {
                request_id: &req_id,
                backend_kind: "pipeline_provider",
                slot_id,
                family: "offline",
                model: &task.model,
                cost_tier: "free_pool",
                created_at_ms: attempt_t0_ms,
                run_id: Some(&run_id),
                logical_task_id: Some(&task.task_id),
                task_id: Some(&task.task_id),
                attempt_id: Some(&att_id),
                reservation_id: Some(&res_id),
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: Some(task_profile_key),
            })?;
            dispatch_started = true;
        }

        let invoke_res = provider_box.invoke(&req, &cancel, &mut |_| {});
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let resp = match invoke_res {
            Ok(r) => r,
            Err(err) => {
                record_worktree_cleanup(wt_guard, &mut store, &run_id, &task.task_id);
                let msg = format!("provider error on attempt {attempt_num}: {err}");
                errors.push(msg.clone());
                let exec_status = if matches!(err, ProviderError::Timeout) {
                    ExecutionStatus::TimedOut
                } else {
                    ExecutionStatus::Failed
                };
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("finish-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: exec_status,
                        summary: msg.clone(),
                    },
                )?;
                let ambiguous = matches!(
                    err,
                    ProviderError::Timeout
                        | ProviderError::StreamTruncated { .. }
                        | ProviderError::Network(_)
                );
                let (settled, held_unknown) = if ambiguous {
                    let out = store.execute_command(
                        &run_id,
                        idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                        next_ts(),
                        Command::MarkBudgetUnknown {
                            reservation_id: res_id.clone(),
                            reason: msg.clone(),
                        },
                    )?;
                    current_state = out.state;
                    (None, Some(task.reserve_per_attempt))
                } else {
                    let out = store.execute_command(
                        &run_id,
                        idem_key(&format!("settle-err-{attempt_num}")).as_deref(),
                        next_ts(),
                        Command::SettleBudget {
                            reservation_id: res_id.clone(),
                            actual_amount: 0,
                            note: Some(msg.clone()),
                        },
                    )?;
                    current_state = out.state;
                    (Some(0), None)
                };
                let err_reason = if matches!(err, ProviderError::Timeout) {
                    "timeout"
                } else {
                    "provider_error"
                };
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    err_reason,
                    settled,
                    &task.budget_unit,
                    attempt_t0_ms,
                    Some(err_reason),
                    Some("transient"),
                    Some(err_reason),
                    0,
                )?;
                let next_q = if ambiguous {
                    QueueStatus::ReconciliationPending
                } else if attempt_num < task.max_attempts {
                    QueueStatus::Queued
                } else {
                    QueueStatus::Failed
                };
                let _ = store.complete_leased_task(&lease, next_q, Some(&msg), wall_now_ms());
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind,
                    reserved: task.reserve_per_attempt,
                    settled,
                    held_unknown,
                    edited_files: Vec::new(),
                    execution_status: exec_status,
                    verification_status: VerificationStatus::NotRun,
                    verification: None,
                    error: Some(msg),
                });
                if ambiguous {
                    break;
                }
                continue;
            }
        };

        let (payload, edited_files, patch_sha256) = match prepare_candidate_with_store(
            &resp.text,
            &wt_dir,
            &test_ci,
            allow_ci.as_ref(),
            attempt_num,
            &failed_patches,
            Some((&store, &baseline_commit)),
        )? {
            CandidateCheck::Ready(payload, paths, patch_sha256) => (payload, paths, patch_sha256),
            CandidateCheck::Rejected {
                mut message,
                kind,
                payload,
                edited_files,
                patch_sha256,
                failure_signature,
            } => {
                record_worktree_cleanup(wt_guard, &mut store, &run_id, &task.task_id);
                let mut early_stopped = false;
                if matches!(kind, Rejection::PreflightRetryable)
                    && let (Some(sha), Some(sig)) =
                        (patch_sha256.as_ref(), failure_signature.as_ref())
                {
                    failed_patches.insert(sha.clone(), sig.clone());
                }
                if matches!(
                    kind,
                    Rejection::DuplicateFailedPatch | Rejection::PreflightRetryable
                ) && let Some(sig) = failure_signature.as_deref()
                {
                    early_stopped = record_failure_signature(
                        sig,
                        &mut last_failure_signature,
                        &mut consecutive_same_signature,
                    );
                }
                if early_stopped && attempt_num < task.max_attempts {
                    message.push_str(&format!(
                        "; early-stopped after {consecutive_same_signature} consecutive identical failures [early_stop_same_signature]"
                    ));
                }
                store.execute_command(
                    &run_id,
                    idem_key(&format!("finish-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: ExecutionStatus::Failed,
                        summary: message.clone(),
                    },
                )?;
                let cost = resolve_attempt_cost(
                    cost_mode,
                    &task.budget_unit,
                    &resp.usage,
                    payload.as_ref().and_then(|p| p.actual_cost),
                    payload.as_ref().is_some_and(|p| p.mark_unknown),
                    payload.as_ref().and_then(|p| p.unknown_reason.as_deref()),
                );
                let (key, note) = match kind {
                    Rejection::Malformed => ("parse-err", "invalid candidate payload JSON"),
                    Rejection::Forbidden => ("edit-err", "rejected candidate edits"),
                    Rejection::NoChange => ("noop", "no-op candidate edit"),
                    Rejection::PreflightRetryable => ("l0-err", "L0 preflight rejected candidate"),
                    Rejection::DuplicateFailedPatch => {
                        ("dup-patch", "duplicate failed patch rejected before L1")
                    }
                };
                let (settled, held_unknown, _) = finalize_attempt_budget(
                    &mut store,
                    &run_id,
                    &res_id,
                    &task.budget_unit,
                    task.reserve_per_attempt,
                    &cost,
                    note,
                    &mut next_ts,
                    &mut errors,
                    &mut current_state,
                    idem_key(&format!("settle-{key}-{attempt_num}")).as_deref(),
                    idem_key(&format!("unknown-{key}-{attempt_num}")).as_deref(),
                )?;
                let is_dup = matches!(kind, Rejection::DuplicateFailedPatch);
                let is_reward_tamper = message.contains("reward_tamper");
                let is_l0 = matches!(kind, Rejection::PreflightRetryable)
                    || message.contains("L0 preflight rejected");
                let fail_reason = if is_dup {
                    "duplicate_failed_patch"
                } else if is_reward_tamper {
                    "reward_tamper"
                } else if is_l0 {
                    "l0_rejected"
                } else {
                    "candidate_rejected"
                };
                let derived_sig = failure_signature.clone().unwrap_or_else(|| match kind {
                    Rejection::Malformed => "l0:malformed".to_string(),
                    Rejection::Forbidden if is_reward_tamper => "l0:reward_tamper".to_string(),
                    Rejection::Forbidden => "l0:forbidden".to_string(),
                    Rejection::NoChange => "l0:noop".to_string(),
                    Rejection::PreflightRetryable => "l0:preflight".to_string(),
                    Rejection::DuplicateFailedPatch => "l0:dup_patch".to_string(),
                });
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "failed",
                    settled,
                    &task.budget_unit,
                    attempt_t0_ms,
                    Some(fail_reason),
                    Some("capability"),
                    Some(fail_reason),
                    0,
                )?;
                if dispatch_started {
                    let v_outcome = if is_reward_tamper {
                        VerificationOutcome::RewardTamper
                    } else {
                        VerificationOutcome::VerifyFailed
                    };
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: v_outcome,
                            failure_signature: Some(&derived_sig),
                            tests_run: None,
                            baseline_tests_run: expected_min_tests,
                            verify_ms: Some(0),
                        },
                    )?;
                }
                if !is_dup
                    && matches!(kind, Rejection::PreflightRetryable | Rejection::Forbidden)
                    && let Some(sha) = patch_sha256.as_deref()
                {
                    let neg_stage = if is_reward_tamper {
                        "l0_reward_tamper"
                    } else {
                        "l0_preflight"
                    };
                    let neg_class = if is_reward_tamper {
                        "reward_tamper"
                    } else {
                        "capability"
                    };
                    redact_and_record_negative_result(
                        &store,
                        Some(&run_id),
                        Some(&task.task_id),
                        &baseline_commit,
                        sha,
                        neg_stage,
                        neg_class,
                        &derived_sig,
                        &message,
                        Some(slot_id),
                        wall_now_ms(),
                    )?;
                }
                let queue =
                    kind.queue_status(held_unknown, attempt_num, task.max_attempts, early_stopped);
                if queue != QueueStatus::Queued {
                    errors.push(message.clone());
                }
                let _ = store.complete_leased_task(&lease, queue, Some(&message), wall_now_ms());
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled,
                    held_unknown,
                    edited_files,
                    execution_status: ExecutionStatus::Failed,
                    verification_status: VerificationStatus::NotRun,
                    verification: None,
                    error: Some(message),
                });
                if queue == QueueStatus::Queued {
                    store.save_checkpoint(&run_id, next_ts())?;
                    continue;
                }
                break;
            }
        };

        let _ = commit_all(
            &wt_dir,
            payload
                .summary
                .as_deref()
                .unwrap_or("axon run candidate commit"),
        )?;
        let verify_res = task.verifier.run(&wt_dir, &task.test_files, &bench_cfg);
        record_worktree_cleanup(wt_guard, &mut store, &run_id, &task.task_id);
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let mut outcome = verify_res?;
        let prior_min_tests = expected_min_tests;
        let gate = task
            .verifier
            .evaluate_outcome("worktree", &outcome, expected_min_tests);
        if outcome.infra_error.is_none() && outcome.tests_run > 0 {
            expected_min_tests = Some(expected_min_tests.unwrap_or(0).max(outcome.tests_run));
        }
        if gate.test_count_regression {
            outcome.passed = false;
        }
        last_verification = Some(outcome.clone());

        let resolved_cost = resolve_attempt_cost(
            cost_mode,
            &task.budget_unit,
            &resp.usage,
            payload.actual_cost,
            payload.mark_unknown,
            payload.unknown_reason.as_deref(),
        );
        let decision = resolved_cost.pre_merge(
            task.reserve_per_attempt,
            current_state.budgets.get(&task.budget_unit),
        );

        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("finish-{attempt_num}")).as_deref(),
            next_ts(),
            Command::FinishExecution {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                status: ExecutionStatus::Succeeded,
                summary: payload
                    .summary
                    .clone()
                    .unwrap_or_else(|| "candidate applied in isolated worktree".into()),
            },
        )?;

        let passed_clean = gate.passed;

        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("verify-{attempt_num}")).as_deref(),
            next_ts(),
            Command::RecordVerification {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                status: if passed_clean {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                exit_code: outcome.exit_code,
                tests_run: outcome.tests_run,
                tests_failed: outcome.tests_failed,
                summary: task.verifier.summary_with_gate("worktree", &gate, &outcome),
            },
        )?;

        if !passed_clean {
            let sig = verification_failure_signature(&outcome, &gate);
            failed_patches.insert(patch_sha256.clone(), sig.clone());
            let early_stopped = record_failure_signature(
                &sig,
                &mut last_failure_signature,
                &mut consecutive_same_signature,
            );
            let (settled, held_unknown, err_opt) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                task.reserve_per_attempt,
                &resolved_cost,
                "attempt logical units",
                &mut next_ts,
                &mut errors,
                &mut current_state,
                idem_key(&format!("settle-{attempt_num}")).as_deref(),
                idem_key(&format!("unknown-{attempt_num}")).as_deref(),
            )?;
            let fail_reason = if gate.test_count_regression {
                "reward_tamper"
            } else {
                "verify_failed"
            };
            finish_pipeline_dispatch(
                &store,
                &req_id,
                dispatch_started,
                "completed",
                settled,
                &task.budget_unit,
                attempt_t0_ms,
                Some(fail_reason),
                Some("capability"),
                Some(fail_reason),
                outcome.duration_ms,
            )?;
            if dispatch_started {
                let v_outcome = if gate.test_count_regression {
                    VerificationOutcome::RewardTamper
                } else {
                    VerificationOutcome::VerifyFailed
                };
                store.record_dispatch_verification(
                    &req_id,
                    &StoredDispatchVerification {
                        outcome: v_outcome,
                        failure_signature: Some(&sig),
                        tests_run: Some(outcome.tests_run),
                        baseline_tests_run: prior_min_tests,
                        verify_ms: Some(outcome.duration_ms),
                    },
                )?;
            }
            let neg_stage = if gate.test_count_regression {
                "l1_reward_tamper"
            } else {
                "l1_verify"
            };
            let neg_summary = gate
                .diagnostic
                .clone()
                .unwrap_or_else(|| task.verifier.summary_with_gate("worktree", &gate, &outcome));
            redact_and_record_negative_result(
                &store,
                Some(&run_id),
                Some(&task.task_id),
                &baseline_commit,
                &patch_sha256,
                neg_stage,
                if gate.test_count_regression {
                    "reward_tamper"
                } else {
                    "capability"
                },
                &sig,
                &neg_summary,
                Some(slot_id),
                wall_now_ms(),
            )?;
            let mut attempt_err = err_opt;
            if gate.test_count_regression && attempt_err.is_none() {
                attempt_err = gate.diagnostic.clone();
            }
            if early_stopped && attempt_num < task.max_attempts {
                let stop_msg = format!(
                    "early-stopped after {consecutive_same_signature} consecutive identical failures [early_stop_same_signature]: {sig}"
                );
                errors.push(stop_msg.clone());
                attempt_err = Some(match attempt_err {
                    Some(prev) => format!("{prev}; {stop_msg}"),
                    None => stop_msg,
                });
            }
            let stop_after = held_unknown.is_some() || early_stopped;
            let next_q = if held_unknown.is_some() {
                QueueStatus::ReconciliationPending
            } else if !early_stopped && attempt_num < task.max_attempts {
                QueueStatus::Queued
            } else {
                QueueStatus::Failed
            };
            let _ =
                store.complete_leased_task(&lease, next_q, attempt_err.as_deref(), wall_now_ms());
            attempt_reports.push(PipelineAttemptReport {
                attempt_id: att_id,
                attempt_number: attempt_num,
                branch,
                source_kind: resp.source_kind,
                reserved: task.reserve_per_attempt,
                settled,
                held_unknown,
                edited_files,
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Failed,
                verification: Some(outcome),
                error: attempt_err,
            });
            if stop_after {
                break;
            }
            if attempt_num < task.max_attempts {
                let _ = store.save_checkpoint(&run_id, next_ts())?;
            }
            continue;
        }

        // Pre-merge budget gate: NEVER merge into the user repository when cost is unknown or exceeds available+reserved.
        let cost_amount = match decision {
            Ok(amount) => amount,
            Err(hold) => {
                let reason = match hold {
                    SettlementHold::Unknown(reason) => reason.to_owned(),
                    SettlementHold::Overrun { actual, capacity } => format!(
                        "budget overrun before merge: unit={}, reserved={}, actual={actual}, capacity={capacity}",
                        task.budget_unit, task.reserve_per_attempt
                    ),
                };
                fs::create_dir_all(&artifacts_dir)?;
                let patch_dest = artifacts_dir.join(format!("{att_id}-settlement-blocked.patch"));
                let _ = preserve_patch(&opts.repo_dir, &baseline_commit, &branch, &patch_dest);
                let diag_dest =
                    artifacts_dir.join(format!("{att_id}-settlement-blocked.diagnostic.txt"));
                let _ = fs::write(&diag_dest, &reason);
                artifacts.push(patch_dest.display().to_string());
                artifacts.push(diag_dest.display().to_string());
                merge_report.patch_path = Some(patch_dest.display().to_string());
                merge_report.diagnostic = Some(reason.clone());
                errors.push(reason.clone());
                let out = store.execute_command(
                    &run_id,
                    idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::MarkBudgetUnknown {
                        reservation_id: res_id.clone(),
                        reason: reason.clone(),
                    },
                )?;
                current_state = out.state;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    None,
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    outcome.duration_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(outcome.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(outcome.duration_ms),
                        },
                    )?;
                }
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::ReconciliationPending,
                    Some(&reason),
                    wall_now_ms(),
                );
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: None,
                    held_unknown: Some(task.reserve_per_attempt),
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: Some(reason),
                });
                break;
            }
        };

        // Verification passed -> optional pre-merge hook -> baseline check -> CAS merge.
        if let Some(hook) = pre_merge_hook {
            hook(&opts.repo_dir);
        }
        let observed_ws = capture_workspace_identity(&opts.repo_dir)?;
        let observed_head = observed_ws.head.commit().to_string();
        let baseline_clean = observed_ws == baseline_ws;
        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("baseline-{attempt_num}")).as_deref(),
            next_ts(),
            Command::RecordBaselineCheck {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                observed_commit: observed_head.clone(),
                clean: baseline_clean,
                reason: if baseline_clean {
                    None
                } else {
                    Some(format!(
                        "workspace or branch drifted before merge: expected=({}), observed=({})",
                        baseline_ws.describe(),
                        observed_ws.describe()
                    ))
                },
            },
        )?;
        merge_report.observed_head = Some(observed_head.clone());

        if !baseline_clean {
            fs::create_dir_all(&artifacts_dir)?;
            let patch_dest = artifacts_dir.join(format!("{att_id}-drift.patch"));
            let _ = preserve_patch(&opts.repo_dir, &baseline_commit, &branch, &patch_dest);
            let diag = format!(
                "baseline/branch drift before merge: expected=({}), observed=({})",
                baseline_ws.describe(),
                observed_ws.describe()
            );
            let diag_dest = artifacts_dir.join(format!("{att_id}-drift.diagnostic.txt"));
            let _ = fs::write(&diag_dest, &diag);
            artifacts.push(patch_dest.display().to_string());
            artifacts.push(diag_dest.display().to_string());
            errors.push(diag.clone());
            let _ = store.execute_command(
                &run_id,
                idem_key(&format!("merge-{attempt_num}")).as_deref(),
                next_ts(),
                Command::RecordMerge {
                    task_id: task.task_id.clone(),
                    attempt_id: att_id.clone(),
                    status: MergeStatus::Drifted,
                    merged_commit: None,
                    patch_path: Some(patch_dest.display().to_string()),
                    diagnostic: Some(diag.clone()),
                },
            )?;
            merge_report.status = MergeStatus::Drifted;
            merge_report.patch_path = Some(patch_dest.display().to_string());
            merge_report.diagnostic = Some(diag);
            settle_failed_delivery(
                &mut store,
                &run_id,
                &res_id,
                &mut next_ts,
                cost_amount,
                &mut current_state,
                idem_key(&format!("settle-{attempt_num}")).as_deref(),
            )?;
            finish_pipeline_dispatch(
                &store,
                &req_id,
                dispatch_started,
                "completed",
                Some(cost_amount),
                &task.budget_unit,
                attempt_t0_ms,
                None,
                None,
                None,
                outcome.duration_ms,
            )?;
            if dispatch_started {
                store.record_dispatch_verification(
                    &req_id,
                    &StoredDispatchVerification {
                        outcome: VerificationOutcome::VerifiedOk,
                        failure_signature: None,
                        tests_run: Some(outcome.tests_run),
                        baseline_tests_run: prior_min_tests,
                        verify_ms: Some(outcome.duration_ms),
                    },
                )?;
            }
            let _ = store.complete_leased_task(
                &lease,
                QueueStatus::Failed,
                merge_report.diagnostic.as_deref(),
                wall_now_ms(),
            );
            attempt_reports.push(PipelineAttemptReport {
                attempt_id: att_id,
                attempt_number: attempt_num,
                branch,
                source_kind: resp.source_kind,
                reserved: task.reserve_per_attempt,
                settled: Some(cost_amount),
                held_unknown: None,
                edited_files,
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Passed,
                verification: Some(outcome),
                error: merge_report.diagnostic.clone(),
            });
            break;
        }

        fs::create_dir_all(&artifacts_dir)?;
        let patch_path = artifacts_dir.join(format!("{att_id}.patch"));
        let merge_outcome = merge_branch_safely_with_identity(
            &opts.repo_dir,
            &baseline_ws,
            &branch,
            &patch_path,
            &format!("merge: deliver verified {}/{}", task.task_id, att_id),
            None,
        )?;

        match merge_outcome {
            MergeOutcome::Applied { merged_commit } => {
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: MergeStatus::Applied,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: None,
                        diagnostic: None,
                    },
                )?;
                merge_report.status = MergeStatus::Applied;
                merge_report.merged_commit = Some(merged_commit.clone());
                let applied_merge_meta = serde_json::json!({
                    "appliedMerge": {
                        "repoDir": opts.repo_dir.display().to_string(),
                        "repoCommonDir": baseline_ws.repo_common_dir.display().to_string(),
                        "worktreeRoot": baseline_ws.worktree_root.display().to_string(),
                        "gitDir": baseline_ws.git_dir.display().to_string(),
                        "baselineCommit": baseline_commit,
                        "mergedCommit": merged_commit,
                        "targetHead": baseline_ws.head,
                        "mergeReceiptPath": merge_receipt_path(&baseline_ws.git_dir, &merged_commit).display().to_string(),
                        "attemptId": att_id,
                        "testFiles": task.test_files,
                        "verifier": task.verifier,
                        "timeoutMs": opts.timeout_ms.max(50),
                    }
                });
                let _ = store.merge_queue_payload_json(
                    &run_id,
                    &task.task_id,
                    &applied_merge_meta,
                    wall_now_ms(),
                );

                let mut pm = task
                    .verifier
                    .run(&opts.repo_dir, &task.test_files, &bench_cfg)?;
                let pm_gate = task
                    .verifier
                    .evaluate_outcome("post-merge", &pm, expected_min_tests);
                if pm_gate.test_count_regression {
                    pm.passed = false;
                }
                post_merge_verify = Some(pm.clone());
                let pm_passed = pm_gate.passed;

                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("post-merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordPostMergeVerification {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: if pm_passed {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: pm.exit_code,
                        tests_run: pm.tests_run,
                        tests_failed: pm.tests_failed,
                        summary: task.verifier.summary_with_gate("post-merge", &pm_gate, &pm),
                    },
                )?;

                let total_verify_ms = outcome.duration_ms.saturating_add(pm.duration_ms);
                if !pm_passed {
                    let pm_sig = verification_failure_signature(&pm, &pm_gate);
                    let rb_dir = artifacts_dir.join(format!("rollback-{att_id}"));
                    let pm_reason = if pm_gate.test_count_regression {
                        pm_gate.diagnostic.clone().unwrap_or_else(|| {
                            "post-merge verification failed [test_count_regression]".into()
                        })
                    } else {
                        "post-merge verification failed".into()
                    };
                    match rollback_merge_with_identity(
                        &opts.repo_dir,
                        &baseline_ws,
                        &merged_commit,
                        Some(&rb_dir),
                    ) {
                        Ok(rb) => {
                            if let Some(p) = rb.patch_path.clone() {
                                artifacts.push(p.clone());
                                merge_report.patch_path = Some(p);
                            }
                            if let Some(d) = rb.diagnostic_path.clone() {
                                artifacts.push(d);
                            }
                            merge_report.status = MergeStatus::RolledBack;
                            merge_report.rolled_back = true;
                            merge_report.diagnostic =
                                Some(format!("{pm_reason}; rolled back cleanly"));
                            let _ = store.execute_command(
                                &run_id,
                                idem_key(&format!("rollback-{attempt_num}")).as_deref(),
                                next_ts(),
                                Command::RecordMerge {
                                    task_id: task.task_id.clone(),
                                    attempt_id: att_id.clone(),
                                    status: MergeStatus::RolledBack,
                                    merged_commit: Some(merged_commit.clone()),
                                    patch_path: merge_report.patch_path.clone(),
                                    diagnostic: merge_report.diagnostic.clone(),
                                },
                            )?;
                        }
                        Err(e) => {
                            let (refusal_patch, refusal_diag) = match &e {
                                GitOpError::RollbackRefused {
                                    patch_path,
                                    diagnostic_path,
                                    ..
                                } => (patch_path.clone(), diagnostic_path.clone()),
                                _ => (None, None),
                            };
                            if let Some(p) = refusal_patch.clone() {
                                artifacts.push(p.clone());
                                merge_report.patch_path = Some(p);
                            }
                            if let Some(d) = refusal_diag.clone() {
                                artifacts.push(d);
                            }
                            let msg = format!("{pm_reason}; post-merge rollback refused: {e}");
                            errors.push(msg.clone());
                            merge_report.status = MergeStatus::Applied;
                            merge_report.rolled_back = false;
                            merge_report.diagnostic = Some(msg.clone());
                            let _ = store.merge_queue_payload_json(
                                &run_id,
                                &task.task_id,
                                &serde_json::json!({
                                    "rollbackRefusal": {
                                        "reason": msg,
                                        "mergedCommit": merged_commit,
                                        "baselineCommit": baseline_commit,
                                        "patchPath": refusal_patch,
                                        "diagnosticPath": refusal_diag,
                                    }
                                }),
                                wall_now_ms(),
                            );
                        }
                    }
                    errors.push(format!("{pm_reason}; delivery blocked"));
                    settle_failed_delivery(
                        &mut store,
                        &run_id,
                        &res_id,
                        &mut next_ts,
                        cost_amount,
                        &mut current_state,
                        idem_key(&format!("settle-{attempt_num}")).as_deref(),
                    )?;
                    let fail_reason = if !merge_report.rolled_back {
                        "rollback_failed"
                    } else if pm_gate.test_count_regression {
                        "reward_tamper"
                    } else {
                        "verify_failed"
                    };
                    finish_pipeline_dispatch(
                        &store,
                        &req_id,
                        dispatch_started,
                        "completed",
                        Some(cost_amount),
                        &task.budget_unit,
                        attempt_t0_ms,
                        Some(fail_reason),
                        Some("capability"),
                        Some(fail_reason),
                        total_verify_ms,
                    )?;
                    if dispatch_started {
                        let v_outcome = if !merge_report.rolled_back {
                            VerificationOutcome::RollbackFailed
                        } else if pm_gate.test_count_regression {
                            VerificationOutcome::RewardTamper
                        } else {
                            VerificationOutcome::VerifyFailed
                        };
                        store.record_dispatch_verification(
                            &req_id,
                            &StoredDispatchVerification {
                                outcome: v_outcome,
                                failure_signature: Some(&pm_sig),
                                tests_run: Some(pm.tests_run),
                                baseline_tests_run: prior_min_tests,
                                verify_ms: Some(total_verify_ms),
                            },
                        )?;
                    }
                    let neg_stage = if !merge_report.rolled_back {
                        "post_merge_rollback_failed"
                    } else {
                        "post_merge_verify"
                    };
                    let neg_class = if pm_gate.test_count_regression {
                        "reward_tamper"
                    } else if !merge_report.rolled_back {
                        "rollback_failed"
                    } else {
                        "capability"
                    };
                    redact_and_record_negative_result(
                        &store,
                        Some(&run_id),
                        Some(&task.task_id),
                        &baseline_commit,
                        &patch_sha256,
                        neg_stage,
                        neg_class,
                        &pm_sig,
                        &pm_reason,
                        Some(slot_id),
                        wall_now_ms(),
                    )?;
                    let _ = store.complete_leased_task(
                        &lease,
                        QueueStatus::Failed,
                        merge_report.diagnostic.as_deref(),
                        wall_now_ms(),
                    );
                    attempt_reports.push(PipelineAttemptReport {
                        attempt_id: att_id,
                        attempt_number: attempt_num,
                        branch,
                        source_kind: resp.source_kind,
                        reserved: task.reserve_per_attempt,
                        settled: Some(cost_amount),
                        held_unknown: None,
                        edited_files,
                        execution_status: ExecutionStatus::Succeeded,
                        verification_status: VerificationStatus::Passed,
                        verification: Some(outcome),
                        error: merge_report.diagnostic.clone(),
                    });
                    break;
                }

                // Settle budget FIRST; never record delivery if settlement fails or becomes unknown.
                match store.execute_command(
                    &run_id,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: res_id.clone(),
                        actual_amount: cost_amount,
                        note: Some(format!("attempt {attempt_num} logical units")),
                    },
                ) {
                    Ok(_) => {}
                    Err(err) => {
                        let reason = format!("settlement failed after post-merge verify: {err}");
                        errors.push(reason.clone());
                        let rb_dir = artifacts_dir.join(format!("rollback-settle-{att_id}"));
                        match rollback_merge_with_identity(
                            &opts.repo_dir,
                            &baseline_ws,
                            &merged_commit,
                            Some(&rb_dir),
                        ) {
                            Ok(rb) => {
                                if let Some(p) = rb.patch_path.clone() {
                                    artifacts.push(p.clone());
                                    merge_report.patch_path = Some(p);
                                }
                                if let Some(d) = rb.diagnostic_path.clone() {
                                    artifacts.push(d);
                                }
                                merge_report.status = MergeStatus::RolledBack;
                                merge_report.rolled_back = true;
                                merge_report.diagnostic = Some(reason.clone());
                                let _ = store.execute_command(
                                    &run_id,
                                    idem_key(&format!("rollback-settle-{attempt_num}")).as_deref(),
                                    next_ts(),
                                    Command::RecordMerge {
                                        task_id: task.task_id.clone(),
                                        attempt_id: att_id.clone(),
                                        status: MergeStatus::RolledBack,
                                        merged_commit: Some(merged_commit.clone()),
                                        patch_path: merge_report.patch_path.clone(),
                                        diagnostic: Some(reason.clone()),
                                    },
                                )?;
                            }
                            Err(rb_err) => {
                                let (refusal_patch, refusal_diag) = match &rb_err {
                                    GitOpError::RollbackRefused {
                                        patch_path,
                                        diagnostic_path,
                                        ..
                                    } => (patch_path.clone(), diagnostic_path.clone()),
                                    _ => (None, None),
                                };
                                if let Some(p) = refusal_patch.clone() {
                                    artifacts.push(p.clone());
                                    merge_report.patch_path = Some(p);
                                }
                                if let Some(d) = refusal_diag.clone() {
                                    artifacts.push(d);
                                }
                                let rb_msg =
                                    format!("rollback refused after settlement failure: {rb_err}");
                                errors.push(rb_msg.clone());
                                merge_report.status = MergeStatus::Applied;
                                merge_report.rolled_back = false;
                                merge_report.diagnostic = Some(rb_msg.clone());
                                let _ = store.merge_queue_payload_json(
                                    &run_id,
                                    &task.task_id,
                                    &serde_json::json!({
                                        "rollbackRefusal": {
                                            "reason": rb_msg,
                                            "mergedCommit": merged_commit,
                                            "baselineCommit": baseline_commit,
                                            "patchPath": refusal_patch,
                                            "diagnosticPath": refusal_diag,
                                        }
                                    }),
                                    wall_now_ms(),
                                );
                            }
                        }
                        let unk = store.execute_command(
                            &run_id,
                            idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                            next_ts(),
                            Command::MarkBudgetUnknown {
                                reservation_id: res_id.clone(),
                                reason: reason.clone(),
                            },
                        )?;
                        current_state = unk.state;
                        let fail_reason = if !merge_report.rolled_back {
                            "rollback_failed"
                        } else {
                            "settlement_failed"
                        };
                        finish_pipeline_dispatch(
                            &store,
                            &req_id,
                            dispatch_started,
                            "completed",
                            None,
                            &task.budget_unit,
                            attempt_t0_ms,
                            Some(fail_reason),
                            Some("transient"),
                            Some(fail_reason),
                            total_verify_ms,
                        )?;
                        if dispatch_started {
                            let v_outcome = if !merge_report.rolled_back {
                                VerificationOutcome::RollbackFailed
                            } else {
                                VerificationOutcome::VerifyFailed
                            };
                            store.record_dispatch_verification(
                                &req_id,
                                &StoredDispatchVerification {
                                    outcome: v_outcome,
                                    failure_signature: Some("post_merge:settlement_failed"),
                                    tests_run: Some(pm.tests_run),
                                    baseline_tests_run: prior_min_tests,
                                    verify_ms: Some(total_verify_ms),
                                },
                            )?;
                        }
                        redact_and_record_negative_result(
                            &store,
                            Some(&run_id),
                            Some(&task.task_id),
                            &baseline_commit,
                            &patch_sha256,
                            "post_merge_settlement",
                            if !merge_report.rolled_back {
                                "rollback_failed"
                            } else {
                                "transient"
                            },
                            "post_merge:settlement_failed",
                            &reason,
                            Some(slot_id),
                            wall_now_ms(),
                        )?;
                        let _ = store.complete_leased_task(
                            &lease,
                            QueueStatus::ReconciliationPending,
                            Some(&reason),
                            wall_now_ms(),
                        );
                        attempt_reports.push(PipelineAttemptReport {
                            attempt_id: att_id,
                            attempt_number: attempt_num,
                            branch,
                            source_kind: resp.source_kind,
                            reserved: task.reserve_per_attempt,
                            settled: None,
                            held_unknown: Some(task.reserve_per_attempt),
                            edited_files,
                            execution_status: ExecutionStatus::Succeeded,
                            verification_status: VerificationStatus::Passed,
                            verification: Some(outcome),
                            error: Some(reason),
                        });
                        break;
                    }
                }
                let del_out = store.execute_command(
                    &run_id,
                    idem_key(&format!("deliver-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordDelivery {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                    },
                )?;
                current_state = del_out.state;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    Some(cost_amount),
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    total_verify_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(pm.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(total_verify_ms),
                        },
                    )?;
                }
                let _ =
                    store.complete_leased_task(&lease, QueueStatus::Completed, None, wall_now_ms());
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: Some(cost_amount),
                    held_unknown: None,
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: None,
                });
                break;
            }
            MergeOutcome::Drifted {
                observed_head,
                patch_path: pp,
                diagnostic,
                ..
            } => {
                artifacts.push(pp.clone());
                errors.push(diagnostic.clone());
                merge_report.status = MergeStatus::Drifted;
                merge_report.observed_head = Some(observed_head);
                merge_report.patch_path = Some(pp.clone());
                merge_report.diagnostic = Some(diagnostic.clone());
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: MergeStatus::Drifted,
                        merged_commit: None,
                        patch_path: Some(pp),
                        diagnostic: Some(diagnostic.clone()),
                    },
                )?;
                settle_failed_delivery(
                    &mut store,
                    &run_id,
                    &res_id,
                    &mut next_ts,
                    cost_amount,
                    &mut current_state,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                )?;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    Some(cost_amount),
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    outcome.duration_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(outcome.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(outcome.duration_ms),
                        },
                    )?;
                }
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::Failed,
                    Some(&diagnostic),
                    wall_now_ms(),
                );
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: Some(cost_amount),
                    held_unknown: None,
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: Some(diagnostic),
                });
                break;
            }
            MergeOutcome::Conflict {
                patch_path: pp,
                diagnostic,
            } => {
                artifacts.push(pp.clone());
                errors.push(diagnostic.clone());
                merge_report.status = MergeStatus::Conflict;
                merge_report.patch_path = Some(pp.clone());
                merge_report.diagnostic = Some(diagnostic.clone());
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: MergeStatus::Conflict,
                        merged_commit: None,
                        patch_path: Some(pp),
                        diagnostic: Some(diagnostic.clone()),
                    },
                )?;
                settle_failed_delivery(
                    &mut store,
                    &run_id,
                    &res_id,
                    &mut next_ts,
                    cost_amount,
                    &mut current_state,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                )?;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    Some(cost_amount),
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    outcome.duration_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(outcome.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(outcome.duration_ms),
                        },
                    )?;
                }
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::Failed,
                    Some(&diagnostic),
                    wall_now_ms(),
                );
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: Some(cost_amount),
                    held_unknown: None,
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: Some(diagnostic),
                });
                break;
            }
        }
    }

    let _ = store.save_checkpoint(&run_id, next_ts())?;
    store.checkpoint_wal()?;

    let replay = SqliteStore::open_read_only(&opts.db_path)?.replay_verify(&run_id)?;
    let final_task = &current_state.tasks[&task.task_id];
    let final_acct = &current_state.budgets[&task.budget_unit];
    let delivery_status = final_task.four_state.delivery_status;
    let ok = replay.ok
        && delivery_status == DeliveryStatus::Delivered
        && errors.is_empty()
        && final_acct.unknown_pending_count == 0;

    if !ok && errors.is_empty() {
        if let Some(last_err) = attempt_reports.iter().rev().find_map(|a| a.error.clone()) {
            errors.push(last_err);
        } else {
            errors.push(format!(
                "pipeline did not reach delivered state (deliveryStatus={delivery_status:?}, replayOk={})",
                replay.ok
            ));
        }
    }

    Ok(PipelineReport {
        schema_version: 1,
        ok,
        replayed_idempotently: false,
        run_id,
        task_id: task.task_id,
        task_spec_hash,
        repo: opts.repo_dir.display().to_string(),
        db: opts.db_path.display().to_string(),
        provider_script_hash,
        provider_source_kind: source_kind,
        worktree: last_worktree,
        attempts: attempt_reports,
        verification: last_verification,
        merge: merge_report,
        post_merge_verify,
        settlement: PipelineSettlementReport {
            unit: final_acct.unit.clone(),
            is_real_currency: final_acct.is_real_currency,
            initial: final_acct.initial,
            available: final_acct.available,
            reserved: final_acct.reserved,
            settled: final_acct.settled,
            unknown_held: final_acct.unknown_held,
            unknown_pending_count: final_acct.unknown_pending_count,
            cost_known: false,
        },
        replay: Some(replay),
        delivery_status,
        errors,
        artifacts,
    })
}

/// Provenance policy separating trusted local script fixtures from upstream HTTP providers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CostProvenanceMode {
    /// Local `--provider-script` mock fixture where candidate `actualCost` is part of the fixture.
    LocalScriptFixture,
    /// Loopback/remote HTTP provider where only authoritative upstream `usage` may confirm cost.
    UpstreamUsageOnly,
}

/// Verified provenance result for one attempt's billing cost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedCost {
    Confirmed { amount: u64, source: &'static str },
    Unknown { reason: String },
}

impl ResolvedCost {
    fn pre_merge(
        &self,
        reserved: u64,
        account: Option<&axon_core::BudgetAccount>,
    ) -> Result<u64, SettlementHold<'_>> {
        // A missing account has no pre-merge capacity, even for the reservation.
        let (reserved, available) = account.map_or((0, 0), |b| (reserved, b.available));
        decide_settlement(reserved, available, self.usage())
    }

    fn usage(&self) -> Result<u64, &str> {
        match self {
            Self::Confirmed { amount, .. } => Ok(*amount),
            Self::Unknown { reason } => Err(reason),
        }
    }

    pub fn confirmed_amount(&self) -> Option<u64> {
        self.usage().ok()
    }

    pub fn is_known(&self) -> bool {
        matches!(self, Self::Confirmed { .. })
    }
}

/// Resolve an attempt's billing cost without letting candidate payload text override upstream
/// usage reports or ignoring unit mismatches / missing costs.
pub fn resolve_attempt_cost(
    mode: CostProvenanceMode,
    expected_unit: &str,
    usage: &UsageReport,
    payload_actual_cost: Option<u64>,
    payload_mark_unknown: bool,
    payload_unknown_reason: Option<&str>,
) -> ResolvedCost {
    if payload_mark_unknown {
        return ResolvedCost::Unknown {
            reason: payload_unknown_reason
                .unwrap_or("attempt explicitly marked unknown")
                .to_string(),
        };
    }
    match &usage.cost {
        CostVisibility::Known { unit, amount } => {
            if unit != expected_unit {
                return ResolvedCost::Unknown {
                    reason: format!(
                        "cost unit mismatch: expected `{expected_unit}`, provider reported `{unit}`"
                    ),
                };
            }
            if let Some(body_amt) = payload_actual_cost
                && body_amt != *amount
            {
                return ResolvedCost::Unknown {
                    reason: format!(
                        "conflicting cost reports: provider usage reported {amount} {unit}, candidate body reported {body_amt}"
                    ),
                };
            }
            ResolvedCost::Confirmed {
                amount: *amount,
                source: "provider_usage",
            }
        }
        CostVisibility::Unknown { reason } => match mode {
            CostProvenanceMode::UpstreamUsageOnly => ResolvedCost::Unknown {
                reason: match payload_actual_cost {
                    Some(body_amt) => {
                        format!("{reason}; refusing untrusted candidate body actualCost={body_amt}")
                    }
                    None => reason.clone(),
                },
            },
            CostProvenanceMode::LocalScriptFixture => {
                if let Some(body_amt) = payload_actual_cost {
                    ResolvedCost::Confirmed {
                        amount: body_amt,
                        source: "local_script_fixture",
                    }
                } else {
                    ResolvedCost::Unknown {
                        reason: reason.clone(),
                    }
                }
            }
        },
    }
}

/// Tuple `(settled_amount, held_unknown_amount, error_message)` returned by [`finalize_attempt_budget`].
pub type BudgetSettlementOutcome = (Option<u64>, Option<u64>, Option<String>);

/// Settle a confirmed cost when within `reserved + available`, or hold the reservation as
/// `UnknownPending` if cost is unknown or would overrun the account balance.
#[allow(clippy::too_many_arguments)]
pub fn finalize_attempt_budget(
    store: &mut SqliteStore,
    run_id: &str,
    res_id: &str,
    budget_unit: &str,
    reserved: u64,
    cost: &ResolvedCost,
    note: &str,
    next_ts: &mut impl FnMut() -> u64,
    errors: &mut Vec<String>,
    current_state: &mut axon_core::KernelState,
    settle_key: Option<&str>,
    unknown_key: Option<&str>,
) -> Result<BudgetSettlementOutcome, PipelineError> {
    let available = current_state
        .budgets
        .get(budget_unit)
        .map_or(0, |b| b.available);
    let (usage, note) = match cost {
        ResolvedCost::Confirmed { amount, source } => {
            (Ok(*amount), Some(format!("{note} ({source})")))
        }
        ResolvedCost::Unknown { reason } => (Err(reason.as_str()), None),
    };
    let reason = match decide_settlement(reserved, available, usage) {
        Ok(amount) => {
            match store.execute_command(
                run_id,
                settle_key,
                next_ts(),
                Command::SettleBudget {
                    reservation_id: res_id.to_string(),
                    actual_amount: amount,
                    note,
                },
            ) {
                Ok(out) => {
                    *current_state = out.state;
                    return Ok((Some(amount), None, None));
                }
                Err(axon_store::StoreError::Core(
                    err @ axon_core::CoreError::BudgetOverrun { .. },
                )) => err.to_string(),
                Err(e) => return Err(PipelineError::Store(e)),
            }
        }
        Err(SettlementHold::Overrun { actual, .. }) => format!(
            "budget overrun in unit {budget_unit}: reserved {reserved}, actual {actual}, available {available}"
        ),
        Err(SettlementHold::Unknown(reason)) => reason.to_owned(),
    };
    errors.push(reason.clone());
    let out = store.execute_command(
        run_id,
        unknown_key,
        next_ts(),
        Command::MarkBudgetUnknown {
            reservation_id: res_id.to_string(),
            reason: reason.clone(),
        },
    )?;
    *current_state = out.state;
    Ok((None, Some(reserved), Some(reason)))
}

// Only reachable after the pre-merge gate accepted a confirmed amount.
// Preserve the original error propagation for failed delivery paths.
fn settle_failed_delivery(
    store: &mut SqliteStore,
    run_id: &str,
    res_id: &str,
    next_ts: &mut impl FnMut() -> u64,
    cost_amount: u64,
    current_state: &mut axon_core::KernelState,
    settle_key: Option<&str>,
) -> Result<(), PipelineError> {
    let out = store.execute_command(
        run_id,
        settle_key,
        next_ts(),
        Command::SettleBudget {
            reservation_id: res_id.to_string(),
            actual_amount: cost_amount,
            note: Some("pipeline logical cost".into()),
        },
    )?;
    *current_state = out.state;
    Ok(())
}

fn record_worktree_cleanup(
    guard: WorktreeGuard<'_>,
    store: &mut SqliteStore,
    run_id: &str,
    task_id: &str,
) {
    if let Some(record) = guard.cleanup() {
        let _ = store.merge_queue_payload_json(
            run_id,
            task_id,
            &serde_json::json!({ "worktreeCleanup": record }),
            wall_now_ms(),
        );
    }
}

/// Map a pipeline verifier to its canonical online routing task profile key.
pub fn task_profile_key_for_verifier(verifier: crate::verifier::Verifier) -> &'static str {
    match verifier {
        crate::verifier::Verifier::Cargo | crate::verifier::Verifier::CargoStrict => {
            axon_router::TASK_PROFILE_WRITER_RUST
        }
        crate::verifier::Verifier::Node => axon_router::TASK_PROFILE_WRITER_JS,
    }
}

/// Convert persisted `negative_results` rows (fetched `ORDER BY id DESC`) into
/// chronological, L0-redacted [`axon_context::NegativeAttemptNote`] items capped at
/// `max_items.min(axon_context::DEFAULT_MAX_NEGATIVE_ITEMS)`.
pub fn stored_negatives_to_attempt_notes(
    rows: &[StoredNegativeResult],
    max_items: usize,
) -> Vec<axon_context::NegativeAttemptNote> {
    let cap = max_items.min(axon_context::DEFAULT_MAX_NEGATIVE_ITEMS);
    if rows.is_empty() || cap == 0 {
        return Vec::new();
    }
    let take = rows.len().min(cap);
    rows[..take]
        .iter()
        .rev()
        .enumerate()
        .map(|(idx, row)| {
            let (failure_signature, _, _) =
                axon_security::l0_redact::redact_text_lossless(&row.failure_signature);
            let (summary, _, _) =
                axon_security::l0_redact::redact_text_lossless(&row.sanitized_summary);
            let patch_sha256_short: String = row.patch_sha256.chars().take(12).collect();
            axon_context::NegativeAttemptNote {
                attempt_number: (idx + 1) as u32,
                patch_sha256_short,
                failure_stage: row.failure_stage.clone(),
                failure_signature,
                summary,
            }
        })
        .collect()
}

/// Assemble a KV-Cache-stable frozen prompt with persisted negative results appended
/// strictly to `mutable_suffix` so `prefix_hash` and `prefix_bytes` stay identical.
pub fn assemble_frozen_prompt_with_stored_negatives(
    system_constraints: &str,
    packed: &axon_context::PackedContext,
    task_suffix: &str,
    stored: &[StoredNegativeResult],
) -> axon_context::FrozenPromptAssembly {
    let notes = stored_negatives_to_attempt_notes(stored, axon_context::DEFAULT_MAX_NEGATIVE_ITEMS);
    axon_context::assemble_frozen_prompt_with_negatives(
        system_constraints,
        packed,
        task_suffix,
        &notes,
    )
}

/// Redact sensitive patterns via L0 before persisting a bounded negative-result record.
/// Never persists raw source code or full prompts.
#[allow(clippy::too_many_arguments)]
pub fn redact_and_record_negative_result(
    store: &SqliteStore,
    run_id: Option<&str>,
    logical_task_id: Option<&str>,
    repo_baseline: &str,
    patch_sha256: &str,
    failure_stage: &str,
    failure_class: &str,
    failure_signature: &str,
    summary: &str,
    slot_id: Option<&str>,
    created_at_ms: u64,
) -> Result<i64, PipelineError> {
    let (redacted_stage, _, _) = axon_security::l0_redact::redact_text_lossless(failure_stage);
    let (redacted_class, _, _) = axon_security::l0_redact::redact_text_lossless(failure_class);
    let (redacted_sig, _, _) = axon_security::l0_redact::redact_text_lossless(failure_signature);
    let (redacted_summary, _, _) = axon_security::l0_redact::redact_text_lossless(summary);
    let redacted_slot = slot_id.map(|s| axon_security::l0_redact::redact_text_lossless(s).0);
    let row_id = store.record_negative_result(&NewNegativeResult {
        run_id,
        logical_task_id,
        repo_baseline,
        patch_sha256,
        failure_stage: &redacted_stage,
        failure_class: &redacted_class,
        failure_signature: &redacted_sig,
        summary: &redacted_summary,
        slot_id: redacted_slot.as_deref(),
        created_at_ms,
    })?;
    Ok(row_id)
}

#[allow(clippy::too_many_arguments)]
fn finish_pipeline_dispatch(
    store: &SqliteStore,
    request_id: &str,
    dispatch_started: bool,
    status: &str,
    settled: Option<u64>,
    budget_unit: &str,
    attempt_t0_ms: u64,
    error_code: Option<&str>,
    failure_class: Option<&str>,
    failure_reason: Option<&str>,
    verify_ms: u64,
) -> Result<(), PipelineError> {
    if !dispatch_started {
        return Ok(());
    }
    let finished_at_ms = wall_now_ms();
    let latency_ms = finished_at_ms.saturating_sub(attempt_t0_ms);
    store.record_dispatch_finish(&StoredDispatchFinish {
        request_id,
        status,
        prompt_tokens: None,
        completion_tokens: None,
        total_tokens: None,
        cached_prompt_tokens: None,
        finish_reason: None,
        cost_known: settled.is_some(),
        cost_unit: settled.map(|_| budget_unit),
        cost_amount: settled,
        latency_ms,
        error_code,
        finished_at_ms,
        empty_output: false,
        failure_class,
        failure_reason,
        timings: StageTimings {
            verify_ms,
            ..StageTimings::default()
        },
        redaction_hits: None,
        redaction_categories: None,
        routing_reason: None,
        routing_snapshot_sha256: None,
    })?;
    Ok(())
}

/// Compute a canonical order- and line-ending-independent SHA-256 digest for candidate edits.
pub fn canonical_patch_sha256(edits: &[(String, String)]) -> String {
    let mut normalized: Vec<(String, String)> = edits
        .iter()
        .map(|(raw_path, content)| {
            let norm_path = axon_core::path::normalize_owned_path(raw_path)
                .unwrap_or_else(|_| raw_path.replace('\\', "/"));
            (norm_path, content.replace("\r\n", "\n"))
        })
        .collect();
    normalized.sort();
    let mut buf = Vec::new();
    for (path, content) in normalized {
        buf.extend_from_slice(&(path.len() as u64).to_le_bytes());
        buf.extend_from_slice(path.as_bytes());
        buf.extend_from_slice(&(content.len() as u64).to_le_bytes());
        buf.extend_from_slice(content.as_bytes());
    }
    sha256_hex(&buf)
}

fn record_failure_signature(sig: &str, last_sig: &mut Option<String>, streak: &mut u32) -> bool {
    if last_sig.as_deref() == Some(sig) {
        *streak = streak.saturating_add(1);
    } else {
        *last_sig = Some(sig.to_string());
        *streak = 1;
    }
    *streak >= MAX_CONSECUTIVE_SAME_SIGNATURE
}

fn verification_failure_signature(
    outcome: &RunOutcome,
    gate: &crate::verifier::VerificationGate,
) -> String {
    if gate.test_count_regression {
        return format!(
            "verify:test_count_regression:run={}:min={}",
            outcome.tests_run, gate.expected_min_tests
        );
    }
    let first_diag = outcome
        .output_excerpt
        .lines()
        .map(str::trim)
        .find(|line| {
            !line.is_empty()
                && (line.starts_with("not ok")
                    || line.contains("AssertionError")
                    || line.contains("Error:")
                    || line.contains("panicked at")
                    || line.contains("FAILED"))
        })
        .unwrap_or("");
    let diag_hash = &sha256_hex(first_diag.as_bytes())[..12];
    format!(
        "verify:infra={:?}:exit={:?}:run={}:fail={}:diag={diag_hash}",
        outcome.infra_error, outcome.exit_code, outcome.tests_run, outcome.tests_failed
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rejection {
    Malformed,
    Forbidden,
    NoChange,
    PreflightRetryable,
    DuplicateFailedPatch,
}

impl Rejection {
    fn queue_status(
        self,
        held_unknown: Option<u64>,
        attempt: u32,
        limit: u32,
        early_stopped: bool,
    ) -> QueueStatus {
        if held_unknown.is_some() {
            QueueStatus::ReconciliationPending
        } else if !early_stopped
            && matches!(
                self,
                Self::NoChange | Self::PreflightRetryable | Self::DuplicateFailedPatch
            )
            && attempt < limit
        {
            QueueStatus::Queued
        } else {
            QueueStatus::Failed
        }
    }
}

#[derive(Debug)]
enum CandidateCheck {
    Ready(CandidatePayload, Vec<String>, String),
    Rejected {
        kind: Rejection,
        message: String,
        // Only a parsed payload can provide local fixture billing information.
        payload: Option<CandidatePayload>,
        edited_files: Vec<String>,
        patch_sha256: Option<String>,
        failure_signature: Option<String>,
    },
}

#[cfg(test)]
fn prepare_candidate(
    text: &str,
    wt_dir: &Path,
    tests: &BTreeSet<String>,
    allowed: Option<&BTreeSet<String>>,
    attempt: u32,
) -> Result<CandidateCheck, PipelineError> {
    let empty = BTreeMap::new();
    prepare_candidate_with_store(text, wt_dir, tests, allowed, attempt, &empty, None)
}

fn prepare_candidate_with_store(
    text: &str,
    wt_dir: &Path,
    tests: &BTreeSet<String>,
    allowed: Option<&BTreeSet<String>>,
    attempt: u32,
    failed_patches: &BTreeMap<String, String>,
    store_lookup: Option<(&SqliteStore, &str)>,
) -> Result<CandidateCheck, PipelineError> {
    let payload: CandidatePayload = match serde_json::from_str(text) {
        Ok(payload) => payload,
        Err(e) => {
            return Ok(CandidateCheck::Rejected {
                kind: Rejection::Malformed,
                message: format!("invalid candidate payload JSON on attempt {attempt}: {e}"),
                payload: None,
                edited_files: Vec::new(),
                patch_sha256: None,
                failure_signature: None,
            });
        }
    };
    let edited_files: Vec<String> = payload
        .edits
        .0
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    let patch_sha256 = canonical_patch_sha256(&payload.edits.0);
    if let Some(prev_sig) = failed_patches.get(&patch_sha256) {
        return Ok(CandidateCheck::Rejected {
            kind: Rejection::DuplicateFailedPatch,
            message: format!(
                "duplicate failed patch rejected before L1 sandbox [duplicate_failed_patch]: sha256={} previously failed with `{prev_sig}`",
                &patch_sha256[..12]
            ),
            edited_files,
            payload: Some(payload),
            patch_sha256: Some(patch_sha256),
            failure_signature: Some(prev_sig.clone()),
        });
    }
    if let Some((store, baseline_commit)) = store_lookup
        && let Some(prev) = store.find_failed_patch(baseline_commit, &patch_sha256)?
    {
        let sha_short: String = patch_sha256.chars().take(12).collect();
        return Ok(CandidateCheck::Rejected {
            kind: Rejection::DuplicateFailedPatch,
            message: format!(
                "duplicate failed patch rejected before L1 sandbox [duplicate_failed_patch]: sha256={sha_short} previously failed with `{}` (cross_run_negative_results)",
                prev.failure_signature
            ),
            edited_files,
            payload: Some(payload),
            patch_sha256: Some(patch_sha256),
            failure_signature: Some(prev.failure_signature),
        });
    }
    // L0 deterministic diff preflight before writing files or entering L1 test sandboxes.
    if let Err((l0_kind, l0_msg)) =
        run_l0_diff_preflight_classified(wt_dir, &payload.edits.0, tests, allowed)
    {
        let sig = (l0_kind == Rejection::PreflightRetryable)
            .then(|| format!("l0:{}", &sha256_hex(l0_msg.as_bytes())[..12]));
        return Ok(CandidateCheck::Rejected {
            kind: l0_kind,
            message: l0_msg,
            edited_files,
            payload: Some(payload),
            patch_sha256: Some(patch_sha256),
            failure_signature: sig,
        });
    }
    let (kind, message) = match safe_write_worktree_edits(wt_dir, &payload.edits.0, tests, allowed)
    {
        Err(err) => (Rejection::Forbidden, err),
        Ok(()) if !is_dirty_tracked(wt_dir)? => (
            Rejection::NoChange,
            format!("candidate edits produced no file changes (empty diff) on attempt {attempt}"),
        ),
        Ok(()) => return Ok(CandidateCheck::Ready(payload, edited_files, patch_sha256)),
    };
    Ok(CandidateCheck::Rejected {
        kind,
        message,
        edited_files,
        payload: Some(payload),
        patch_sha256: Some(patch_sha256),
        failure_signature: None,
    })
}

/// Run millisecond L0 candidate diff preflight (scope, size, conflict markers, lexical + JS AST).
/// Short-circuits before writing edits or launching L1 LPAC / Node sandboxes.
pub fn run_l0_diff_preflight(
    wt_dir: &Path,
    edits: &[(String, String)],
    test_files_ci: &BTreeSet<String>,
    allow_files_ci: Option<&BTreeSet<String>>,
) -> Result<(), String> {
    run_l0_diff_preflight_classified(wt_dir, edits, test_files_ci, allow_files_ci)
        .map_err(|(_, m)| m)
}

fn run_l0_diff_preflight_classified(
    wt_dir: &Path,
    edits: &[(String, String)],
    test_files_ci: &BTreeSet<String>,
    allow_files_ci: Option<&BTreeSet<String>>,
) -> Result<(), (Rejection, String)> {
    let mut baseline = BTreeMap::new();
    for (rel, _) in edits {
        let norm = rel.replace('\\', "/");
        if !rel.contains("..")
            && !norm.starts_with('/')
            && !(norm.len() >= 2 && norm.as_bytes()[1] == b':')
        {
            let full = wt_dir.join(rel);
            if full.is_file()
                && let Ok(text) = fs::read_to_string(&full)
            {
                baseline.insert(norm, text.replace("\r\n", "\n"));
            }
        }
    }
    let normalized_edits: Vec<(String, String)> = edits
        .iter()
        .map(|(k, v)| (k.clone(), v.replace("\r\n", "\n")))
        .collect();
    let rules = axon_security::l0_preflight::PreflightRules {
        read_only_test_files_ci: test_files_ci.clone(),
        allow_files_ci: allow_files_ci.cloned(),
        ..axon_security::l0_preflight::PreflightRules::default()
    };
    let report = axon_security::l0_preflight::preflight_candidate_edits(
        &normalized_edits,
        &baseline,
        &rules,
    );
    if !report.ok {
        let is_reward_tamper = report
            .issues
            .iter()
            .any(|i| i.code.starts_with("reward_tamper_"));
        let kind = if is_reward_tamper
            || report.issues.iter().any(|i| {
                matches!(
                    i.code,
                    "out_of_scope"
                        | "readonly_test_file"
                        | "unsafe_path"
                        | "duplicate_path"
                        | "binary_nul"
                        | "empty_edits"
                )
            }) {
            Rejection::Forbidden
        } else if report.issues.iter().all(|i| i.code == "noop_edit") {
            Rejection::NoChange
        } else {
            Rejection::PreflightRetryable
        };
        let tag = if is_reward_tamper {
            "capability/reward_tamper"
        } else {
            "capability/l0_rejected"
        };
        return Err((
            kind,
            format!("L0 preflight rejected [{tag}]: {}", report.summary()),
        ));
    }
    for (rel, content) in edits {
        let lower = rel.to_ascii_lowercase();
        if (lower.ends_with(".js")
            || lower.ends_with(".mjs")
            || lower.ends_with(".cjs")
            || lower.ends_with(".jsx"))
            && let Err(msg) = axon_context::index::check_js_syntax(content)
        {
            return Err((
                Rejection::PreflightRetryable,
                format!("L0 preflight rejected [capability/l0_rejected]: [js_ast:{rel}] {msg}"),
            ));
        }
    }
    Ok(())
}

/// Strictly validate and apply candidate edits inside an isolated worktree.
pub fn safe_write_worktree_edits(
    wt_dir: &Path,
    edits: &[(String, String)],
    test_files_ci: &BTreeSet<String>,
    allow_files_ci: Option<&BTreeSet<String>>,
) -> Result<(), String> {
    if edits.is_empty() {
        return Err("candidate response contained empty edits".into());
    }
    let canon_root = wt_dir
        .canonicalize()
        .map_err(|e| format!("failed to canonicalize worktree root: {e}"))?;
    let mut seen_ci = BTreeSet::new();
    let mut validated = Vec::with_capacity(edits.len());

    for (rel, content) in edits {
        let rel_path = validate_relative_path(rel)
            .map_err(|r| format!("unsafe edit path `{rel}` rejected: {r}"))?;
        let norm = norm_ci(rel);
        if norm == ".git" || norm.starts_with(".git/") {
            return Err(format!("editing `.git` path `{rel}` is forbidden"));
        }
        if !seen_ci.insert(norm.clone()) {
            return Err(format!("duplicate edit path `{rel}` (case-insensitive)"));
        }
        if test_files_ci.contains(&norm) {
            return Err(format!(
                "edit path `{rel}` attempts to overwrite read-only test file"
            ));
        }
        if let Some(allowed) = allow_files_ci
            && !allowed.contains(&norm)
        {
            return Err(format!(
                "edit path `{rel}` is outside task allowFiles scope"
            ));
        }
        validated.push((rel.as_str(), rel_path, content.as_str()));
    }

    // Pre-check every path before writing any byte to avoid partial dirty edits.
    for (rel, rel_path, _) in &validated {
        let mut cursor = wt_dir.to_path_buf();
        let comps: Vec<_> = rel_path.components().collect();
        for (idx, comp) in comps.iter().enumerate() {
            let Component::Normal(name) = comp else {
                return Err(format!("disallowed path component in `{rel}`"));
            };
            cursor.push(name);
            let is_leaf = idx + 1 == comps.len();
            if let Ok(meta) = fs::symlink_metadata(&cursor) {
                if meta.file_type().is_symlink() {
                    return Err(format!("symlink escape rejected at `{rel}`"));
                }
                if !is_leaf && !meta.is_dir() {
                    return Err(format!("parent component for `{rel}` is not a directory"));
                }
            }
        }
    }

    for (rel, rel_path, content) in validated {
        let mut cursor = wt_dir.to_path_buf();
        let comps: Vec<_> = rel_path.components().collect();
        for (idx, comp) in comps.iter().enumerate() {
            let Component::Normal(name) = comp else {
                return Err(format!("disallowed path component in `{rel}`"));
            };
            cursor.push(name);
            let is_leaf = idx + 1 == comps.len();
            if !is_leaf && !cursor.exists() {
                fs::create_dir(&cursor)
                    .map_err(|e| format!("failed to create directory for `{rel}`: {e}"))?;
            }
            if !is_leaf {
                let canon_dir = cursor
                    .canonicalize()
                    .map_err(|e| format!("failed to canonicalize `{rel}` parent: {e}"))?;
                if !canon_dir.starts_with(&canon_root) {
                    return Err(format!("directory for `{rel}` escaped worktree root"));
                }
            }
        }
        fs::write(&cursor, content).map_err(|e| format!("failed to write `{rel}`: {e}"))?;
    }
    Ok(())
}

/// Read filtered repository inputs and run `test_files`
/// through `axon_bench::run_task_variant`.
pub fn run_dir_node_tests(
    repo_dir: &Path,
    test_files: &[String],
    cfg: &BenchConfig,
) -> Result<RunOutcome, PipelineError> {
    axon_security::Operation::GeneratedCode.check(axon_security::Level::L0)?;
    let all_files = axon_bench::sandbox::node_inputs(repo_dir)?;

    let test_ci: BTreeSet<String> = test_files.iter().map(|t| norm_ci(t)).collect();
    let mut code = BTreeMap::new();
    let mut tests = BTreeMap::new();
    for (rel, content) in all_files {
        if test_ci.contains(&norm_ci(&rel)) {
            tests.insert(rel, content);
        } else {
            code.insert(rel, content);
        }
    }
    for tf in test_files {
        if !tests.keys().any(|k| norm_ci(k) == norm_ci(tf)) {
            return Err(PipelineError::InvalidTaskSpec(format!(
                "test file `{tf}` not found as a regular file in repository"
            )));
        }
    }
    Ok(run_task_variant(&code, &tests, cfg))
}

#[cfg(test)]
mod settlement_tests {
    use super::*;

    #[test]
    fn absent_account_has_zero_pre_merge_capacity() {
        let confirmed = |amount| ResolvedCost::Confirmed {
            amount,
            source: "fixture",
        };
        assert_eq!(confirmed(0).pre_merge(30, None), Ok(0));
        assert_eq!(
            confirmed(1).pre_merge(30, None),
            Err(SettlementHold::Overrun {
                actual: 1,
                capacity: 0
            })
        );
    }

    #[test]
    fn failed_delivery_propagates_ledger_rejection_without_a_second_command() {
        let dir = TempDir::new().unwrap();
        let mut store = SqliteStore::open(dir.path().join("failed.db")).unwrap();
        store
            .execute_command(
                "run",
                None,
                1,
                Command::InitializeRun {
                    budgets: vec![BudgetUnitSpec {
                        unit: "u".into(),
                        initial: 100,
                        is_real_currency: false,
                    }],
                },
            )
            .unwrap();
        store
            .execute_command(
                "run",
                None,
                2,
                Command::CreateTask {
                    task_id: "t".into(),
                    title: "test".into(),
                },
            )
            .unwrap();
        let mut state = store
            .execute_command(
                "run",
                None,
                3,
                Command::ReserveBudget {
                    reservation_id: "r".into(),
                    task_id: "t".into(),
                    unit: "u".into(),
                    amount: 30,
                },
            )
            .unwrap()
            .state;
        let seq = state.last_seq;
        let err = settle_failed_delivery(
            &mut store,
            "run",
            "r",
            &mut || 4,
            101,
            &mut state,
            Some("settle"),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            PipelineError::Store(axon_store::StoreError::Core(
                axon_core::CoreError::BudgetOverrun { .. }
            ))
        ));
        let replay = store.replay_verify("run").unwrap();
        assert!(replay.ok);
        assert_eq!(replay.final_seq, seq);
        assert_eq!(replay.budgets[0].reserved, 30);
        assert_eq!(replay.budgets[0].unknown_held, 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_provider_init_is_offline_and_distrusts_payload_cost() {
        let initialized = init_pipeline_provider(&PipelineProviderSource::LoopbackUrl(
            "http://127.0.0.1:0".into(),
        ))
        .expect("loopback initialization should succeed without network I/O");

        assert!(initialized.script_hash.is_none());
        assert_eq!(initialized.source_kind, ProviderSourceKind::Mock);
        assert_eq!(initialized.provider.source_kind(), ProviderSourceKind::Mock);
        assert_eq!(initialized.cost_mode, CostProvenanceMode::UpstreamUsageOnly);

        let resolved = resolve_attempt_cost(
            initialized.cost_mode,
            DEFAULT_BUDGET_UNIT,
            &UsageReport::unknown("upstream usage missing"),
            Some(10),
            false,
            None,
        );
        assert!(!resolved.is_known());
        assert_eq!(resolved.confirmed_amount(), None);
        assert!(matches!(
            resolved,
            ResolvedCost::Unknown { ref reason }
                if reason.contains("refusing untrusted candidate body actualCost=10")
        ));
    }
}

#[cfg(test)]
mod candidate_tests {
    use super::*;

    #[test]
    fn only_known_noops_with_attempts_left_are_retried() {
        for kind in [
            Rejection::Malformed,
            Rejection::Forbidden,
            Rejection::NoChange,
            Rejection::DuplicateFailedPatch,
        ] {
            assert_eq!(
                kind.queue_status(Some(0), 1, 2, false),
                QueueStatus::ReconciliationPending
            );
            assert_eq!(kind.queue_status(None, 2, 2, false), QueueStatus::Failed);
            assert_eq!(kind.queue_status(None, 1, 3, true), QueueStatus::Failed);
            let expected = if matches!(kind, Rejection::NoChange | Rejection::DuplicateFailedPatch)
            {
                QueueStatus::Queued
            } else {
                QueueStatus::Failed
            };
            assert_eq!(kind.queue_status(None, 1, 2, false), expected);
        }
    }

    #[test]
    fn canonical_patch_hash_is_order_separator_and_crlf_invariant() {
        let a = vec![
            ("src/a.rs".to_string(), "fn a() {}\n".to_string()),
            ("src/b.rs".to_string(), "fn b() {}\n".to_string()),
        ];
        let b = vec![
            ("./src\\b.rs".to_string(), "fn b() {}\r\n".to_string()),
            ("src\\a.rs".to_string(), "fn a() {}\r\n".to_string()),
        ];
        let c = vec![
            ("src/a.rs".to_string(), "fn a() { 1 }\n".to_string()),
            ("src/b.rs".to_string(), "fn b() {}\n".to_string()),
        ];
        assert_eq!(canonical_patch_sha256(&a), canonical_patch_sha256(&b));
        assert_ne!(canonical_patch_sha256(&a), canonical_patch_sha256(&c));
    }

    #[test]
    fn task_spec_min_tests_run_is_optional_and_rejects_zero() {
        let legacy: TaskSpec = serde_json::from_value(serde_json::json!({
            "taskId": "legacy",
            "title": "Legacy",
            "prompt": "Fix",
            "testFiles": ["test/a.test.mjs"]
        }))
        .unwrap();
        assert_eq!(legacy.min_tests_run, None);
        assert!(legacy.validate().is_ok());

        let valid: TaskSpec = serde_json::from_value(serde_json::json!({
            "taskId": "strict-count",
            "title": "Strict",
            "prompt": "Fix",
            "testFiles": ["test/a.test.mjs"],
            "minTestsRun": 3
        }))
        .unwrap();
        assert_eq!(valid.min_tests_run, Some(3));
        assert!(valid.validate().is_ok());

        let zero: TaskSpec = serde_json::from_value(serde_json::json!({
            "taskId": "zero",
            "title": "Zero",
            "prompt": "Fix",
            "testFiles": ["test/a.test.mjs"],
            "minTestsRun": 0
        }))
        .unwrap();
        assert!(zero.validate().is_err());
    }

    #[test]
    fn malformed_forbidden_and_noop_edits_keep_distinct_billing_inputs() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        crate::git_ops::init_temp_git_repo(dir).unwrap();
        fs::write(dir.join("x.js"), "unchanged").unwrap();
        commit_all(dir, "base").unwrap();
        let protected = BTreeSet::from(["test.js".to_owned()]);
        for (raw, expected, amount) in [
            ("{", Rejection::Malformed, None),
            (
                r#"{"edits":{"test.js":"bad"},"actualCost":5}"#,
                Rejection::Forbidden,
                Some(5),
            ),
            (
                r#"{"edits":{"x.js":"unchanged"},"actualCost":7}"#,
                Rejection::NoChange,
                Some(7),
            ),
        ] {
            let CandidateCheck::Rejected { kind, payload, .. } =
                prepare_candidate(raw, dir, &protected, None, 1).unwrap()
            else {
                panic!("expected rejection")
            };
            assert_eq!(kind, expected);
            assert_eq!(payload.and_then(|p| p.actual_cost), amount);
            assert!(!is_dirty_tracked(dir).unwrap());
        }
        let added =
            prepare_candidate(r#"{"edits":{"new.js":"added"}}"#, dir, &protected, None, 1).unwrap();
        assert!(matches!(added, CandidateCheck::Ready(_, files, _) if files == ["new.js"]));
    }
}
