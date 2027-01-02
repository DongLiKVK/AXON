//! Durable correlation journal for idempotent phase dispatch and safe reconciliation.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use axon_core::sha256_hex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::phase_budget::sanitize_strict_usage_value;

pub const CORRELATION_SCHEMA_VERSION: u32 = 1;
const LOCK_POLL_ATTEMPTS: usize = 20;
const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(10);
const WRONG_WORKSPACE_ERR: &str = "correlation record belongs to a different workspace";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CorrelationState {
    PreDispatch,
    Accepted,
    Running,
    DispatchUnknown,
    CompletedUnverified,
    Failed,
    Stopped,
    RejectedPreflight,
}

impl CorrelationState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::CompletedUnverified | Self::Failed | Self::Stopped | Self::RejectedPreflight
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::PreDispatch => "pre_dispatch",
            Self::Accepted => "accepted",
            Self::Running => "running",
            Self::DispatchUnknown => "dispatch_unknown",
            Self::CompletedUnverified => "completed_unverified",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
            Self::RejectedPreflight => "rejected_preflight",
        }
    }

    fn acceptance_state(self) -> &'static str {
        if self == Self::DispatchUnknown { "unknown" } else { self.as_str() }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionPath {
    DirectReturn,
    Async,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CorrelationRequest {
    pub phase_id: String,
    pub idempotency_key: Option<String>,
    pub request_sha256: String,
    pub workspace_root_hash: String,
    pub project: Option<String>,
    pub goal_id: Option<String>,
    pub run_id: Option<String>,
    pub attempt_id: Option<String>,
    pub epoch: Option<u64>,
    pub base_head: Option<String>,
    pub execution_path: ExecutionPath,
    pub now_sec: u64,
}

impl CorrelationRequest {
    pub fn effective_key(&self) -> String {
        self.idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.phase_id)
            .to_owned()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CorrelationRecord {
    pub schema_version: u32,
    pub correlation_key: String,
    pub phase_id: String,
    pub idempotency_key: Option<String>,
    pub request_sha256: String,
    pub workspace_root_hash: String,
    pub project: Option<String>,
    pub goal_id: Option<String>,
    pub run_id: Option<String>,
    pub attempt_id: Option<String>,
    pub epoch: Option<u64>,
    pub base_head: Option<String>,
    pub execution_path: ExecutionPath,
    pub state: CorrelationState,
    pub acceptance_state: String,
    pub job_id: Option<String>,
    pub observation_degraded: bool,
    pub observation_note: Option<String>,
    pub backend_accepted_count: u64,
    pub backend_executed_count: u64,
    pub created_at_sec: u64,
    pub updated_at_sec: u64,
    pub terminal_report: Option<Value>,
    pub late_events: Vec<Value>,
    pub record_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobReverseIndex {
    job_id: String,
    key_sha256: String,
    workspace_root_hash: String,
}

/// Exclusive per-key lock file removed automatically on drop.
#[derive(Debug)]
pub struct CorrelationLock {
    path: PathBuf,
}

impl CorrelationLock {
    fn try_acquire(path: PathBuf, now_sec: u64) -> Result<Option<Self>, String> {
        let parent = path.parent().ok_or_else(|| "lock path has no parent".to_string())?;
        fs::create_dir_all(parent).map_err(|e| format!("create lock dir: {e}"))?;
        let mut file = match OpenOptions::new().create_new(true).write(true).open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => return Ok(None),
            Err(e) => return Err(format!("acquire correlation lock: {e}")),
        };
        let meta = json!({ "pid": std::process::id(), "createdAtSec": now_sec, "nonce": Uuid::new_v4().to_string() });
        let write_res = (|| -> std::io::Result<()> {
            file.write_all(&serde_json::to_vec(&meta).map_err(|e| std::io::Error::new(ErrorKind::InvalidData, e))?)?;
            file.sync_all()
        })();
        if let Err(e) = write_res {
            let _ = fs::remove_file(&path);
            return Err(format!("write correlation lock metadata: {e}"));
        }
        Ok(Some(Self { path }))
    }
}

impl Drop for CorrelationLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[derive(Debug)]
pub enum BeginDecision {
    ProceedFresh { guard: CorrelationLock, record: CorrelationRecord },
    ReplayTerminal(CorrelationRecord),
    ActiveInFlight(CorrelationRecord),
    BlockedUnknown(CorrelationRecord),
    DigestConflict { expected: String, actual: String, existing_state: CorrelationState },
    Corrupt(String),
}

#[derive(Debug, Clone)]
pub struct PhaseReconciler {
    journal_dir: PathBuf,
}

impl PhaseReconciler {
    pub fn new(journal_dir: PathBuf) -> Self {
        Self { journal_dir }
    }

    pub fn journal_dir(&self) -> &Path {
        &self.journal_dir
    }

    /// Acquire lock and atomically persist `PreDispatch` before any backend send.
    pub fn begin_correlated_phase(&self, req: &CorrelationRequest) -> BeginDecision {
        let key = req.effective_key();
        if req.workspace_root_hash.trim().is_empty() || key.trim().is_empty() || req.request_sha256.trim().is_empty() {
            return BeginDecision::Corrupt("workspace_root_hash, key, and request_sha256 must be non-empty".into());
        }
        let key_hash = scoped_key_sha256(&req.workspace_root_hash, &key);
        let guard = match CorrelationLock::try_acquire(self.subpath("locks", &key_hash, "lock"), req.now_sec) {
            Ok(Some(g)) => g,
            Ok(None) => return self.await_existing_record(req, &key, &key_hash),
            Err(e) => return BeginDecision::Corrupt(e),
        };
        match self.read_verified_by_hash(&key_hash, &req.workspace_root_hash) {
            Ok(Some(existing)) => classify_existing(existing, &req.request_sha256),
            Ok(None) => {
                let mut record = new_pre_dispatch_record(req, key);
                if let Err(e) = self.save_record_atomic(&key_hash, &mut record) {
                    return BeginDecision::Corrupt(e);
                }
                BeginDecision::ProceedFresh { guard, record }
            }
            Err(e) => BeginDecision::Corrupt(e),
        }
    }

    /// Record backend acceptance (or immediate running); forbids `job_id` on `DirectReturn`.
    pub fn record_accepted(
        &self, ws: &str, key: &str, real_job_id: Option<&str>, running: bool, now_sec: u64,
    ) -> Result<CorrelationRecord, String> {
        let (key_hash, mut rec) = self.load_for_mutation(ws, key)?;
        if rec.execution_path == ExecutionPath::DirectReturn && real_job_id.is_some() {
            return Err("direct_return execution path must not attach a job_id".into());
        }
        if rec.state.is_terminal() {
            return Err("cannot transition terminal correlation record to accepted".into());
        }
        if let Some(job_id) = real_job_id {
            let trimmed = job_id.trim();
            if trimmed.is_empty() { return Err("job_id must not be empty".into()); }
            if rec.job_id.as_deref().is_some_and(|e| e != trimmed) {
                return Err("conflicting job_id for existing correlation record".into());
            }
            self.write_job_index(ws, &key_hash, trimmed)?;
            rec.job_id = Some(trimmed.to_owned());
        }
        match rec.state {
            CorrelationState::PreDispatch | CorrelationState::DispatchUnknown => {
                rec.backend_accepted_count = rec.backend_accepted_count.saturating_add(1);
                set_state(&mut rec, if running { CorrelationState::Running } else { CorrelationState::Accepted });
            }
            CorrelationState::Accepted if running => set_state(&mut rec, CorrelationState::Running),
            _ => {}
        }
        if running && rec.backend_executed_count == 0 { rec.backend_executed_count = 1; }
        self.persist_updated(&key_hash, rec, now_sec)
    }

    /// Mark invocation as running, incrementing `backend_executed_count` once if 0.
    pub fn record_running(&self, ws: &str, key: &str, now_sec: u64) -> Result<CorrelationRecord, String> {
        let (key_hash, mut rec) = self.load_for_mutation(ws, key)?;
        if rec.state.is_terminal() {
            return Err("cannot transition terminal correlation record to running".into());
        }
        set_state(&mut rec, CorrelationState::Running);
        if rec.backend_executed_count == 0 { rec.backend_executed_count = 1; }
        self.persist_updated(&key_hash, rec, now_sec)
    }

    /// Record observation degradation without downgrading accepted or running state.
    pub fn record_observation_degraded(
        &self, ws: &str, key: &str, reason: &str, now_sec: u64,
    ) -> Result<CorrelationRecord, String> {
        let (key_hash, mut rec) = self.load_for_mutation(ws, key)?;
        rec.observation_degraded = true;
        rec.observation_note = Some(reason.to_owned());
        self.persist_updated(&key_hash, rec, now_sec)
    }

    /// Set `DispatchUnknown` only when not already terminal, accepted, or running.
    pub fn record_dispatch_unknown(
        &self, ws: &str, key: &str, detail: Value, now_sec: u64,
    ) -> Result<CorrelationRecord, String> {
        let (key_hash, mut rec) = self.load_for_mutation(ws, key)?;
        if matches!(rec.state, CorrelationState::PreDispatch | CorrelationState::DispatchUnknown) {
            set_state(&mut rec, CorrelationState::DispatchUnknown);
            rec.observation_degraded = true;
            rec.observation_note = Some(detail.to_string());
            return self.persist_updated(&key_hash, rec, now_sec);
        }
        Ok(rec)
    }

    /// Persist terminal state once; subsequent deliveries append to `late_events`.
    pub fn record_terminal(
        &self, ws: &str, key: &str, state: CorrelationState, report: Value, now_sec: u64,
    ) -> Result<(CorrelationRecord, bool), String> {
        if !state.is_terminal() { return Err(format!("state '{}' is not terminal", state.as_str())); }
        let (key_hash, mut rec) = self.load_for_mutation(ws, key)?;
        if rec.state.is_terminal() {
            rec.late_events.push(sanitize_late_event(now_sec, state, &report));
            return self.persist_updated(&key_hash, rec, now_sec).map(|r| (r, true));
        }
        set_state(&mut rec, state);
        rec.terminal_report = Some(report);
        rec.observation_degraded = false;
        self.persist_updated(&key_hash, rec, now_sec).map(|r| (r, false))
    }

    /// Read-only reconciliation lookup strictly scoped to `workspace_root_hash`.
    pub fn reconcile_lookup(
        &self, ws: &str, phase_id: Option<&str>, idempotency_key: Option<&str>, job_id: Option<&str>,
    ) -> Result<Option<CorrelationRecord>, String> {
        if ws.trim().is_empty() { return Err("workspace_root_hash must not be empty".into()); }
        for candidate in [idempotency_key, phase_id].into_iter().flatten() {
            let trimmed = candidate.trim();
            if trimmed.is_empty() { continue; }
            if let Some(rec) = self.read_verified_by_hash(&scoped_key_sha256(ws, trimmed), ws)? {
                return Ok(Some(rec));
            }
        }
        match job_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(jid) => self.lookup_by_job_id(ws, jid),
            None => Ok(None),
        }
    }

    fn await_existing_record(&self, req: &CorrelationRequest, key: &str, key_hash: &str) -> BeginDecision {
        for attempt in 0..=LOCK_POLL_ATTEMPTS {
            match self.read_verified_by_hash(key_hash, &req.workspace_root_hash) {
                Ok(Some(existing)) => return classify_existing(existing, &req.request_sha256),
                Ok(None) if attempt < LOCK_POLL_ATTEMPTS => thread::sleep(LOCK_POLL_INTERVAL),
                Ok(None) => break,
                Err(e) => return BeginDecision::Corrupt(e),
            }
        }
        let mut fallback = new_pre_dispatch_record(req, key.to_owned());
        set_state(&mut fallback, CorrelationState::DispatchUnknown);
        fallback.observation_degraded = true;
        fallback.observation_note = Some("concurrent lock held without readable persisted record".into());
        BeginDecision::BlockedUnknown(fallback)
    }

    fn load_for_mutation(&self, ws: &str, key: &str) -> Result<(String, CorrelationRecord), String> {
        if ws.trim().is_empty() || key.trim().is_empty() {
            return Err("workspace_root_hash and key must not be empty".into());
        }
        let key_hash = scoped_key_sha256(ws, key.trim());
        let record = self.read_verified_by_hash(&key_hash, ws)?.ok_or_else(|| "correlation record not found".to_string())?;
        Ok((key_hash, record))
    }

    fn persist_updated(&self, key_hash: &str, mut rec: CorrelationRecord, now_sec: u64) -> Result<CorrelationRecord, String> {
        rec.updated_at_sec = rec.updated_at_sec.max(now_sec);
        self.save_record_atomic(key_hash, &mut rec)?;
        Ok(rec)
    }

    fn lookup_by_job_id(&self, ws: &str, job_id: &str) -> Result<Option<CorrelationRecord>, String> {
        let Some(index) = read_json_if_exists::<JobReverseIndex>(&self.subpath("jobs", &sha256_hex(job_id.as_bytes()), "json"), "job index")? else {
            return Ok(None);
        };
        if index.workspace_root_hash != ws { return Err(WRONG_WORKSPACE_ERR.into()); }
        if index.job_id != job_id { return Err("job reverse index id mismatch".into()); }
        self.read_verified_by_hash(&index.key_sha256, ws)
    }

    fn write_job_index(&self, ws: &str, key_hash: &str, job_id: &str) -> Result<(), String> {
        let path = self.subpath("jobs", &sha256_hex(job_id.as_bytes()), "json");
        if let Some(existing) = read_json_if_exists::<JobReverseIndex>(&path, "job index")? {
            if existing.workspace_root_hash != ws { return Err(WRONG_WORKSPACE_ERR.into()); }
            if existing.key_sha256 != key_hash { return Err("job_id is already bound to a different correlation key".into()); }
            return Ok(());
        }
        let entry = JobReverseIndex { job_id: job_id.to_owned(), key_sha256: key_hash.to_owned(), workspace_root_hash: ws.to_owned() };
        write_atomic(&path, &serde_json::to_vec_pretty(&entry).map_err(|e| format!("serialize job index: {e}"))?)
    }

    fn read_verified_by_hash(&self, key_hash: &str, expected_ws: &str) -> Result<Option<CorrelationRecord>, String> {
        let Some(record) = read_json_if_exists::<CorrelationRecord>(&self.subpath("records", key_hash, "json"), "correlation record")? else {
            return Ok(None);
        };
        if record.schema_version != CORRELATION_SCHEMA_VERSION {
            return Err(format!("unsupported correlation schema version {}", record.schema_version));
        }
        if record.workspace_root_hash != expected_ws { return Err(WRONG_WORKSPACE_ERR.into()); }
        if record.execution_path == ExecutionPath::DirectReturn && record.job_id.is_some() {
            return Err("corrupt correlation record: direct_return must not carry job_id".into());
        }
        if record.record_sha256.is_empty() || record.record_sha256 != compute_record_sha256(&record)? {
            return Err("correlation record sha256 integrity check failed".into());
        }
        Ok(Some(record))
    }

    fn save_record_atomic(&self, key_hash: &str, record: &mut CorrelationRecord) -> Result<String, String> {
        record.schema_version = CORRELATION_SCHEMA_VERSION;
        if record.execution_path == ExecutionPath::DirectReturn && record.job_id.is_some() {
            return Err("direct_return execution path must not carry job_id".into());
        }
        let digest = compute_record_sha256(record)?;
        record.record_sha256 = digest.clone();
        let bytes = serde_json::to_vec_pretty(record).map_err(|e| format!("serialize correlation record: {e}"))?;
        write_atomic(&self.subpath("records", key_hash, "json"), &bytes)?;
        Ok(digest)
    }

    fn subpath(&self, dir: &str, hash: &str, ext: &str) -> PathBuf {
        self.journal_dir.join(dir).join(format!("{hash}.{ext}"))
    }
}

fn set_state(rec: &mut CorrelationRecord, state: CorrelationState) {
    rec.state = state;
    rec.acceptance_state = state.acceptance_state().to_owned();
}

fn read_json_if_exists<T: serde::de::DeserializeOwned>(path: &Path, label: &str) -> Result<Option<T>, String> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("read {label}: {e}")),
    };
    serde_json::from_slice(&bytes).map(Some).map_err(|e| format!("malformed {label} JSON: {e}"))
}

fn new_pre_dispatch_record(req: &CorrelationRequest, key: String) -> CorrelationRecord {
    CorrelationRecord {
        schema_version: CORRELATION_SCHEMA_VERSION,
        correlation_key: key,
        phase_id: req.phase_id.clone(),
        idempotency_key: req.idempotency_key.clone(),
        request_sha256: req.request_sha256.clone(),
        workspace_root_hash: req.workspace_root_hash.clone(),
        project: req.project.clone(),
        goal_id: req.goal_id.clone(),
        run_id: req.run_id.clone(),
        attempt_id: req.attempt_id.clone(),
        epoch: req.epoch,
        base_head: req.base_head.clone(),
        execution_path: req.execution_path,
        state: CorrelationState::PreDispatch,
        acceptance_state: CorrelationState::PreDispatch.acceptance_state().to_owned(),
        job_id: None,
        observation_degraded: false,
        observation_note: None,
        backend_accepted_count: 0,
        backend_executed_count: 0,
        created_at_sec: req.now_sec,
        updated_at_sec: req.now_sec,
        terminal_report: None,
        late_events: Vec::new(),
        record_sha256: String::new(),
    }
}

fn classify_existing(existing: CorrelationRecord, request_sha256: &str) -> BeginDecision {
    if existing.request_sha256 != request_sha256 {
        return BeginDecision::DigestConflict {
            expected: existing.request_sha256,
            actual: request_sha256.to_owned(),
            existing_state: existing.state,
        };
    }
    match existing.state {
        CorrelationState::CompletedUnverified
        | CorrelationState::Failed
        | CorrelationState::Stopped
        | CorrelationState::RejectedPreflight => BeginDecision::ReplayTerminal(existing),
        CorrelationState::Accepted | CorrelationState::Running => BeginDecision::ActiveInFlight(existing),
        CorrelationState::PreDispatch | CorrelationState::DispatchUnknown => BeginDecision::BlockedUnknown(existing),
    }
}

fn sanitize_late_event(now_sec: u64, attempted_state: CorrelationState, report: &Value) -> Value {
    json!({
        "recordedAtSec": now_sec,
        "attemptedState": attempted_state.as_str(),
        "summary": report.get("summary").cloned().unwrap_or(Value::Null),
        "usage": report.get("usage").map(sanitize_strict_usage_value).unwrap_or(Value::Null),
    })
}

fn scoped_key_sha256(workspace_root_hash: &str, key: &str) -> String {
    sha256_hex(format!("{workspace_root_hash}\0{key}").as_bytes())
}

fn compute_record_sha256(record: &CorrelationRecord) -> Result<String, String> {
    let mut value = serde_json::to_value(record).map_err(|e| format!("convert correlation record: {e}"))?;
    if let Some(obj) = value.as_object_mut() {
        obj.remove("recordSha256");
    }
    let bytes = serde_json::to_vec(&canonicalize_json(&value))
        .map_err(|e| format!("encode canonical correlation record: {e}"))?;
    Ok(sha256_hex(&bytes))
}

fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<&str, Value> = map.iter().map(|(k, v)| (k.as_str(), canonicalize_json(v))).collect();
            Value::Object(sorted.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        other => other.clone(),
    }
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = target.parent().ok_or_else(|| "target path has no parent".to_string())?;
    fs::create_dir_all(parent).map_err(|e| format!("create journal subdir: {e}"))?;
    let name = target.file_name().and_then(|n| n.to_str()).ok_or_else(|| "invalid file name".to_string())?;
    let tmp_path = parent.join(format!("{name}.tmp.{}", Uuid::new_v4()));
    let write_res = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new().create_new(true).write(true).open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("write temp file: {e}"));
    }
    if let Err(e) = fs::rename(&tmp_path, target) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("replace file atomically: {e}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(ws: &str, phase: &str, key: Option<&str>, digest: &str, path: ExecutionPath) -> CorrelationRequest {
        CorrelationRequest {
            phase_id: phase.into(),
            idempotency_key: key.map(str::to_owned),
            request_sha256: digest.into(),
            workspace_root_hash: ws.into(),
            project: Some("demo".into()),
            goal_id: Some("g1".into()),
            run_id: Some("r1".into()),
            attempt_id: Some("a1".into()),
            epoch: Some(1),
            base_head: Some("deadbeef".into()),
            execution_path: path,
            now_sec: 100,
        }
    }

    #[test]
    fn begin_replay_conflict_and_unknown_guard() {
        let dir = tempfile::tempdir().unwrap();
        let rec = PhaseReconciler::new(dir.path().to_path_buf());
        let r1 = req("ws1", "p1", Some("k1"), "sha-a", ExecutionPath::Async);

        let BeginDecision::ProceedFresh { guard, record } = rec.begin_correlated_phase(&r1) else {
            panic!("expected ProceedFresh");
        };
        assert_eq!(record.state, CorrelationState::PreDispatch);
        assert_eq!(record.acceptance_state, "pre_dispatch");
        drop(guard);

        assert!(matches!(rec.begin_correlated_phase(&r1), BeginDecision::BlockedUnknown(_)));
        let r_diff = req("ws1", "p1", Some("k1"), "sha-b", ExecutionPath::Async);
        assert!(matches!(
            rec.begin_correlated_phase(&r_diff),
            BeginDecision::DigestConflict { existing_state: CorrelationState::PreDispatch, .. }
        ));

        let acc = rec.record_accepted("ws1", "k1", Some("job-9"), false, 105).unwrap();
        assert_eq!(acc.backend_accepted_count, 1);
        assert_eq!(acc.job_id.as_deref(), Some("job-9"));
        assert!(matches!(rec.begin_correlated_phase(&r1), BeginDecision::ActiveInFlight(_)));

        let deg = rec.record_observation_degraded("ws1", "k1", "poll timeout", 110).unwrap();
        assert!(deg.observation_degraded);
        assert_eq!(deg.state, CorrelationState::Accepted);

        let (term, late) = rec
            .record_terminal("ws1", "k1", CorrelationState::CompletedUnverified, json!({"summary": "ok"}), 120)
            .unwrap();
        assert!(!late);
        assert_eq!(term.state, CorrelationState::CompletedUnverified);
        assert!(!term.observation_degraded);

        let (term2, late2) = rec
            .record_terminal(
                "ws1",
                "k1",
                CorrelationState::Failed,
                json!({"summary": "late fail", "usage": {"totalTokens": 5, "usageKnown": true}}),
                125,
            )
            .unwrap();
        assert!(late2);
        assert_eq!(term2.state, CorrelationState::CompletedUnverified);
        assert_eq!(term2.late_events.len(), 1);
        assert!(matches!(rec.begin_correlated_phase(&r1), BeginDecision::ReplayTerminal(_)));
    }

    #[test]
    fn direct_return_rejects_job_id_and_workspace_is_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let rec = PhaseReconciler::new(dir.path().to_path_buf());
        let r = req("ws-a", "p1", None, "sha-1", ExecutionPath::DirectReturn);
        let BeginDecision::ProceedFresh { guard, .. } = rec.begin_correlated_phase(&r) else {
            panic!("expected ProceedFresh");
        };
        drop(guard);

        assert!(rec.record_accepted("ws-a", "p1", Some("fake-job"), false, 101).is_err());
        let ok = rec.record_accepted("ws-a", "p1", None, true, 102).unwrap();
        assert_eq!(ok.state, CorrelationState::Running);
        assert_eq!(ok.job_id, None);
        assert_eq!(ok.backend_executed_count, 1);

        assert!(rec.reconcile_lookup("ws-b", Some("p1"), None, None).unwrap().is_none());
        let found = rec.reconcile_lookup("ws-a", Some("p1"), None, None).unwrap().unwrap();
        assert_eq!(found.correlation_key, "p1");
    }

    #[test]
    fn job_lookup_blocks_foreign_workspace_and_tamper() {
        let dir = tempfile::tempdir().unwrap();
        let rec = PhaseReconciler::new(dir.path().to_path_buf());
        let r = req("ws-owner", "p2", Some("k2"), "sha-2", ExecutionPath::Async);
        let BeginDecision::ProceedFresh { guard, .. } = rec.begin_correlated_phase(&r) else {
            panic!("expected ProceedFresh");
        };
        drop(guard);
        rec.record_accepted("ws-owner", "k2", Some("job-secret"), false, 110).unwrap();

        assert!(rec.reconcile_lookup("ws-other", None, None, Some("job-secret")).is_err());
        let found = rec.reconcile_lookup("ws-owner", None, None, Some("job-secret")).unwrap().unwrap();
        assert_eq!(found.phase_id, "p2");

        let path = rec.subpath("records", &scoped_key_sha256("ws-owner", "k2"), "json");
        let raw = fs::read_to_string(&path).unwrap().replace("accepted", "failed");
        fs::write(&path, raw).unwrap();
        assert!(matches!(rec.begin_correlated_phase(&r), BeginDecision::Corrupt(_)));
    }
}
