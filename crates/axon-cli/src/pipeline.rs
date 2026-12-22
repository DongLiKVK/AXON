//! Complete offline task execution pipeline (`axon run`).
//!
//! Wires `axon-provider` (scripted mock or loopback HTTP mock protocol) -> isolated Git worktree ->
//! validated file edits -> real `node --test` verification -> `axon-core`/`axon-store` events &
//! budget ledger -> baseline-drift check -> CAS merge -> post-merge `node --test` (or
//! non-destructive rollback) -> WAL checkpoint -> strict read-only replay verification.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axon_bench::{BenchConfig, RunOutcome, run_task_variant, validate_relative_path};
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
    sha256_hex,
};
use axon_provider::{
    CostVisibility, LegacyAxonAdapter, Provider, ProviderError, ProviderRequest, ProviderResponse,
    ProviderSourceKind, StreamEvent, UsageReport,
};
use axon_store::{QueueStatus, ReplayVerification, SqliteStore};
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
#[serde(rename_all = "camelCase")]
pub struct TaskSpec {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub task_id: String,
    pub title: String,
    pub prompt: String,
    pub test_files: Vec<String>,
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

    let (provider_box, provider_script_hash, source_kind, cost_mode): (
        Box<dyn Provider>,
        Option<String>,
        ProviderSourceKind,
        CostProvenanceMode,
    ) = match &opts.provider {
        PipelineProviderSource::ScriptPath(path) => {
            let bytes = fs::read(path)?;
            let hash = sha256_hex(&bytes);
            let spec: ScriptedProviderSpec = serde_json::from_slice(&bytes)?;
            let p = ScriptedMockProvider::new(spec)?;
            (
                Box::new(p),
                Some(hash),
                ProviderSourceKind::Mock,
                CostProvenanceMode::LocalScriptFixture,
            )
        }
        PipelineProviderSource::LoopbackUrl(url) => {
            validate_loopback_url(url)?;
            let p = LegacyAxonAdapter::new_mock_protocol_client(url.clone());
            (
                Box::new(p),
                None,
                ProviderSourceKind::Mock,
                CostProvenanceMode::UpstreamUsageOnly,
            )
        }
    };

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

        let cancel = AtomicBool::new(false);
        let req = ProviderRequest {
            request_id: format!("{run_id}-{att_id}"),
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

        let invoke_res = provider_box.invoke(&req, &cancel, &mut |_| {});
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let resp = match invoke_res {
            Ok(r) => r,
            Err(err) => {
                if let Some(cleanup_rec) = wt_guard.cleanup() {
                    let _ = store.merge_queue_payload_json(
                        &run_id,
                        &task.task_id,
                        &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                        wall_now_ms(),
                    );
                }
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

        let payload: CandidatePayload = match serde_json::from_str(&resp.text) {
            Ok(p) => p,
            Err(e) => {
                if let Some(cleanup_rec) = wt_guard.cleanup() {
                    let _ = store.merge_queue_payload_json(
                        &run_id,
                        &task.task_id,
                        &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                        wall_now_ms(),
                    );
                }
                let msg = format!("invalid candidate payload JSON on attempt {attempt_num}: {e}");
                errors.push(msg.clone());
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("finish-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: ExecutionStatus::Failed,
                        summary: msg.clone(),
                    },
                )?;
                let parse_cost = resolve_attempt_cost(
                    cost_mode,
                    &task.budget_unit,
                    &resp.usage,
                    None,
                    false,
                    None,
                );
                let (settled, held_unknown, _) = finalize_attempt_budget(
                    &mut store,
                    &run_id,
                    &res_id,
                    &task.budget_unit,
                    task.reserve_per_attempt,
                    &parse_cost,
                    "invalid candidate payload JSON",
                    &mut next_ts,
                    &mut errors,
                    &mut current_state,
                    idem_key(&format!("settle-parse-err-{attempt_num}")).as_deref(),
                    idem_key(&format!("unknown-parse-err-{attempt_num}")).as_deref(),
                )?;
                let _ = store.complete_leased_task(
                    &lease,
                    if held_unknown.is_some() {
                        QueueStatus::ReconciliationPending
                    } else {
                        QueueStatus::Failed
                    },
                    Some(&msg),
                    wall_now_ms(),
                );
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled,
                    held_unknown,
                    edited_files: Vec::new(),
                    execution_status: ExecutionStatus::Failed,
                    verification_status: VerificationStatus::NotRun,
                    verification: None,
                    error: Some(msg),
                });
                break;
            }
        };

        let edited_files: Vec<String> = payload.edits.0.iter().map(|(k, _)| k.clone()).collect();
        if let Err(err_msg) =
            safe_write_worktree_edits(&wt_dir, &payload.edits.0, &test_ci, allow_ci.as_ref())
        {
            if let Some(cleanup_rec) = wt_guard.cleanup() {
                let _ = store.merge_queue_payload_json(
                    &run_id,
                    &task.task_id,
                    &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                    wall_now_ms(),
                );
            }
            errors.push(err_msg.clone());
            let _ = store.execute_command(
                &run_id,
                idem_key(&format!("finish-{attempt_num}")).as_deref(),
                next_ts(),
                Command::FinishExecution {
                    task_id: task.task_id.clone(),
                    attempt_id: att_id.clone(),
                    status: ExecutionStatus::Failed,
                    summary: err_msg.clone(),
                },
            )?;
            let edit_cost = resolve_attempt_cost(
                cost_mode,
                &task.budget_unit,
                &resp.usage,
                payload.actual_cost,
                payload.mark_unknown,
                payload.unknown_reason.as_deref(),
            );
            let (settled, held_unknown, _) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                task.reserve_per_attempt,
                &edit_cost,
                "rejected candidate edits",
                &mut next_ts,
                &mut errors,
                &mut current_state,
                idem_key(&format!("settle-edit-err-{attempt_num}")).as_deref(),
                idem_key(&format!("unknown-edit-err-{attempt_num}")).as_deref(),
            )?;
            let _ = store.complete_leased_task(
                &lease,
                if held_unknown.is_some() {
                    QueueStatus::ReconciliationPending
                } else {
                    QueueStatus::Failed
                },
                Some(&err_msg),
                wall_now_ms(),
            );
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
                error: Some(err_msg),
            });
            break;
        }

        if !is_dirty_tracked(&wt_dir)? {
            if let Some(cleanup_rec) = wt_guard.cleanup() {
                let _ = store.merge_queue_payload_json(
                    &run_id,
                    &task.task_id,
                    &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                    wall_now_ms(),
                );
            }
            let msg = format!(
                "candidate edits produced no file changes (empty diff) on attempt {attempt_num}"
            );
            errors.push(msg.clone());
            let _ = store.execute_command(
                &run_id,
                idem_key(&format!("finish-{attempt_num}")).as_deref(),
                next_ts(),
                Command::FinishExecution {
                    task_id: task.task_id.clone(),
                    attempt_id: att_id.clone(),
                    status: ExecutionStatus::Failed,
                    summary: msg.clone(),
                },
            )?;
            let noop_cost = resolve_attempt_cost(
                cost_mode,
                &task.budget_unit,
                &resp.usage,
                payload.actual_cost,
                payload.mark_unknown,
                payload.unknown_reason.as_deref(),
            );
            let (settled, held_unknown, _) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                task.reserve_per_attempt,
                &noop_cost,
                "no-op candidate edit",
                &mut next_ts,
                &mut errors,
                &mut current_state,
                idem_key(&format!("settle-noop-{attempt_num}")).as_deref(),
                idem_key(&format!("unknown-noop-{attempt_num}")).as_deref(),
            )?;
            let stop_after = held_unknown.is_some();
            let _ = store.complete_leased_task(
                &lease,
                if stop_after {
                    QueueStatus::ReconciliationPending
                } else if attempt_num < task.max_attempts {
                    QueueStatus::Queued
                } else {
                    QueueStatus::Failed
                },
                Some(&msg),
                wall_now_ms(),
            );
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
                error: Some(msg),
            });
            if stop_after {
                break;
            }
            if attempt_num < task.max_attempts {
                let _ = store.save_checkpoint(&run_id, next_ts())?;
            }
            continue;
        }

        let _ = commit_all(
            &wt_dir,
            payload
                .summary
                .as_deref()
                .unwrap_or("axon run candidate commit"),
        )?;
        let verify_res = run_dir_node_tests(&wt_dir, &task.test_files, &bench_cfg);
        if let Some(cleanup_rec) = wt_guard.cleanup() {
            let _ = store.merge_queue_payload_json(
                &run_id,
                &task.task_id,
                &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                wall_now_ms(),
            );
        }
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let outcome = verify_res?;
        last_verification = Some(outcome.clone());

        let resolved_cost = resolve_attempt_cost(
            cost_mode,
            &task.budget_unit,
            &resp.usage,
            payload.actual_cost,
            payload.mark_unknown,
            payload.unknown_reason.as_deref(),
        );
        let cost_amount = resolved_cost.confirmed_amount().unwrap_or(0);
        let settleable_cap = current_state
            .budgets
            .get(&task.budget_unit)
            .map_or(0, |b| b.available.saturating_add(task.reserve_per_attempt));
        let budget_overrun_reason = match &resolved_cost {
            ResolvedCost::Confirmed { amount, .. } if *amount > settleable_cap => Some(format!(
                "budget overrun before merge: unit={}, reserved={}, actual={amount}, capacity={settleable_cap}",
                task.budget_unit, task.reserve_per_attempt
            )),
            _ => None,
        };
        let settlement_invalid = matches!(resolved_cost, ResolvedCost::Unknown { .. })
            || budget_overrun_reason.is_some();
        let invalid_reason = budget_overrun_reason
            .clone()
            .or_else(|| match &resolved_cost {
                ResolvedCost::Unknown { reason } => Some(reason.clone()),
                ResolvedCost::Confirmed { .. } => None,
            });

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

        let passed_clean = outcome.infra_error.is_none()
            && outcome.passed
            && outcome.exit_code == Some(0)
            && outcome.tests_run > 0
            && outcome.tests_failed == 0;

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
                summary: if passed_clean {
                    "worktree node --test passed".into()
                } else {
                    format!(
                        "worktree node --test failed (infra={:?}, failed={})",
                        outcome.infra_error, outcome.tests_failed
                    )
                },
            },
        )?;

        if !passed_clean {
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
            let stop_after = held_unknown.is_some();
            let next_q = if stop_after {
                QueueStatus::ReconciliationPending
            } else if attempt_num < task.max_attempts {
                QueueStatus::Queued
            } else {
                QueueStatus::Failed
            };
            let _ = store.complete_leased_task(&lease, next_q, err_opt.as_deref(), wall_now_ms());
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
                error: err_opt,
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
        if settlement_invalid {
            let reason = invalid_reason.clone().unwrap_or_else(|| {
                format!(
                    "settlement ambiguous or exceeds budget: cost={cost_amount}, reserved={}",
                    task.reserve_per_attempt
                )
            });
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
            let (settled, held_unknown) = settle_or_unknown(
                &mut store,
                &run_id,
                &res_id,
                &mut next_ts,
                cost_amount,
                task.reserve_per_attempt,
                settlement_invalid,
                invalid_reason.as_deref(),
                &mut errors,
                &mut current_state,
                idem_key(&format!("settle-{attempt_num}")).as_deref(),
                idem_key(&format!("unknown-{attempt_num}")).as_deref(),
            )?;
            let _ = store.complete_leased_task(
                &lease,
                if held_unknown.is_some() {
                    QueueStatus::ReconciliationPending
                } else {
                    QueueStatus::Failed
                },
                merge_report.diagnostic.as_deref(),
                wall_now_ms(),
            );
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
                        "timeoutMs": opts.timeout_ms.max(50),
                    }
                });
                let _ = store.merge_queue_payload_json(
                    &run_id,
                    &task.task_id,
                    &applied_merge_meta,
                    wall_now_ms(),
                );

                let pm = run_dir_node_tests(&opts.repo_dir, &task.test_files, &bench_cfg)?;
                post_merge_verify = Some(pm.clone());
                let pm_passed = pm.infra_error.is_none()
                    && pm.passed
                    && pm.exit_code == Some(0)
                    && pm.tests_run > 0
                    && pm.tests_failed == 0;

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
                        summary: if pm_passed {
                            "post-merge node --test passed".into()
                        } else {
                            format!(
                                "post-merge node --test failed (infra={:?}, failed={})",
                                pm.infra_error, pm.tests_failed
                            )
                        },
                    },
                )?;

                if !pm_passed {
                    let rb_dir = artifacts_dir.join(format!("rollback-{att_id}"));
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
                                Some("post-merge verification failed; rolled back cleanly".into());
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
                            let msg = format!("post-merge rollback refused: {e}");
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
                    errors.push("post-merge verification failed; delivery blocked".into());
                    let (settled, held_unknown) = settle_or_unknown(
                        &mut store,
                        &run_id,
                        &res_id,
                        &mut next_ts,
                        cost_amount,
                        task.reserve_per_attempt,
                        settlement_invalid,
                        invalid_reason.as_deref(),
                        &mut errors,
                        &mut current_state,
                        idem_key(&format!("settle-{attempt_num}")).as_deref(),
                        idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                    )?;
                    let _ = store.complete_leased_task(
                        &lease,
                        if held_unknown.is_some() {
                            QueueStatus::ReconciliationPending
                        } else {
                            QueueStatus::Failed
                        },
                        merge_report.diagnostic.as_deref(),
                        wall_now_ms(),
                    );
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
                let (settled, held_unknown) = settle_or_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    &mut next_ts,
                    cost_amount,
                    task.reserve_per_attempt,
                    settlement_invalid,
                    invalid_reason.as_deref(),
                    &mut errors,
                    &mut current_state,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                    idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                )?;
                let _ = store.complete_leased_task(
                    &lease,
                    if held_unknown.is_some() {
                        QueueStatus::ReconciliationPending
                    } else {
                        QueueStatus::Failed
                    },
                    Some(&diagnostic),
                    wall_now_ms(),
                );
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
                let (settled, held_unknown) = settle_or_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    &mut next_ts,
                    cost_amount,
                    task.reserve_per_attempt,
                    settlement_invalid,
                    invalid_reason.as_deref(),
                    &mut errors,
                    &mut current_state,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                    idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                )?;
                let _ = store.complete_leased_task(
                    &lease,
                    if held_unknown.is_some() {
                        QueueStatus::ReconciliationPending
                    } else {
                        QueueStatus::Failed
                    },
                    Some(&diagnostic),
                    wall_now_ms(),
                );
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
        errors.push(format!(
            "pipeline did not reach delivered state (deliveryStatus={delivery_status:?}, replayOk={})",
            replay.ok
        ));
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
    pub fn confirmed_amount(&self) -> Option<u64> {
        match self {
            Self::Confirmed { amount, .. } => Some(*amount),
            Self::Unknown { .. } => None,
        }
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
    let cap = reserved.saturating_add(available);

    match cost {
        ResolvedCost::Confirmed { amount, source } if *amount <= cap => {
            match store.execute_command(
                run_id,
                settle_key,
                next_ts(),
                Command::SettleBudget {
                    reservation_id: res_id.to_string(),
                    actual_amount: *amount,
                    note: Some(format!("{note} ({source})")),
                },
            ) {
                Ok(out) => {
                    *current_state = out.state;
                    Ok((Some(*amount), None, None))
                }
                Err(axon_store::StoreError::Core(
                    err @ axon_core::CoreError::BudgetOverrun { .. },
                )) => {
                    let reason = err.to_string();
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
                Err(e) => Err(PipelineError::Store(e)),
            }
        }
        ResolvedCost::Confirmed { amount, .. } => {
            let reason = format!(
                "budget overrun in unit {budget_unit}: reserved {reserved}, actual {amount}, available {available}"
            );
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
        ResolvedCost::Unknown { reason } => {
            let msg = reason.clone();
            errors.push(msg.clone());
            let out = store.execute_command(
                run_id,
                unknown_key,
                next_ts(),
                Command::MarkBudgetUnknown {
                    reservation_id: res_id.to_string(),
                    reason: msg.clone(),
                },
            )?;
            *current_state = out.state;
            Ok((None, Some(reserved), Some(msg)))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn settle_or_unknown(
    store: &mut SqliteStore,
    run_id: &str,
    res_id: &str,
    next_ts: &mut impl FnMut() -> u64,
    cost_amount: u64,
    reserved: u64,
    settlement_invalid: bool,
    unknown_reason: Option<&str>,
    errors: &mut Vec<String>,
    current_state: &mut axon_core::KernelState,
    settle_key: Option<&str>,
    unknown_key: Option<&str>,
) -> Result<(Option<u64>, Option<u64>), PipelineError> {
    if settlement_invalid {
        let reason = unknown_reason.map(ToOwned::to_owned).unwrap_or_else(|| {
            format!("settlement invalid: cost={cost_amount}, reserved={reserved}")
        });
        errors.push(reason.clone());
        let out = store.execute_command(
            run_id,
            unknown_key,
            next_ts(),
            Command::MarkBudgetUnknown {
                reservation_id: res_id.to_string(),
                reason,
            },
        )?;
        *current_state = out.state;
        Ok((None, Some(reserved)))
    } else {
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
        Ok((Some(cost_amount), None))
    }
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

/// Read all regular files from `repo_dir` (skipping `.git` and symlinks) and run `test_files`
/// through `axon_bench::run_task_variant`.
pub fn run_dir_node_tests(
    repo_dir: &Path,
    test_files: &[String],
    cfg: &BenchConfig,
) -> Result<RunOutcome, PipelineError> {
    let mut all_files = BTreeMap::new();
    collect_regular_files(repo_dir, repo_dir, &mut all_files)?;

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

fn collect_regular_files(
    root: &Path,
    dir: &Path,
    out: &mut BTreeMap<String, String>,
) -> Result<(), PipelineError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name == ".git" || name == "node_modules" {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_regular_files(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| PipelineError::InvalidTaskSpec(e.to_string()))?
                .to_string_lossy()
                .replace('\\', "/");
            if validate_relative_path(&rel).is_err() {
                continue;
            }
            if let Ok(text) = fs::read_to_string(&path) {
                out.insert(rel, text);
            }
        }
    }
    Ok(())
}
