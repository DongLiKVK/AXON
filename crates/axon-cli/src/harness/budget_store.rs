//! Durable, tamper-evident budget ledger persistence and strict usage validation.
//!
//! Ensures restarts cannot raise a token cap, reset prior spend or failed-attempt charges,
//! discard active reservations, or accept zero-token claims for non-empty model output.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use axon_core::sha256_hex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::phase_budget::{
    BudgetEnforcementCapability, BudgetEvent, LedgerRestoreState, PhaseBudgetLedger, UsageSample,
    evaluate_usage_sample,
};

pub const BUDGET_STORE_SCHEMA_VERSION: u32 = 1;

/// Durable budget ledger record persisted outside the workspace working tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedBudgetRecord {
    pub schema_version: u32,
    pub workspace_root_hash: String,
    pub scope_key: String,
    pub max_total_tokens: Option<u64>,
    pub known_spent_floor: u64,
    pub failed_attempts_tokens: u64,
    pub usage_complete: bool,
    pub unknown_reason: Option<String>,
    pub active_reservations: BTreeMap<String, u64>,
    pub settled_calls: BTreeSet<String>,
    pub stop_reason: Option<String>,
    pub events: Vec<BudgetEvent>,
    pub record_sha256: String,
}

/// Atomic, integrity-checked store for [`PersistedBudgetRecord`] files.
#[derive(Debug, Clone)]
pub struct BudgetStore {
    journal_dir: PathBuf,
}

impl BudgetStore {
    pub fn new(journal_dir: PathBuf) -> Self {
        Self { journal_dir }
    }

    pub fn journal_dir(&self) -> &Path {
        &self.journal_dir
    }

    /// Load an existing verified budget record or initialize and persist a new one.
    ///
    /// A restart may tighten (lower) `max_total_tokens`, but can never raise or remove an
    /// existing cap or reset spent tokens, failed-attempt tokens, reservations, or unknown flags.
    pub fn load_or_init(
        &self,
        workspace_root_hash: &str,
        scope_key: &str,
        max_total_tokens: Option<u64>,
    ) -> Result<PersistedBudgetRecord, String> {
        validate_scope(workspace_root_hash, scope_key)?;
        let path = self.budget_path(workspace_root_hash, scope_key);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                let mut fresh = PersistedBudgetRecord {
                    schema_version: BUDGET_STORE_SCHEMA_VERSION,
                    workspace_root_hash: workspace_root_hash.to_owned(),
                    scope_key: scope_key.to_owned(),
                    max_total_tokens,
                    known_spent_floor: 0,
                    failed_attempts_tokens: 0,
                    usage_complete: true,
                    unknown_reason: None,
                    active_reservations: BTreeMap::new(),
                    settled_calls: BTreeSet::new(),
                    stop_reason: None,
                    events: Vec::new(),
                    record_sha256: String::new(),
                };
                self.save_atomic(&mut fresh)?;
                return Ok(fresh);
            }
            Err(err) => return Err(format!("read budget record: {err}")),
        };

        let mut record: PersistedBudgetRecord = serde_json::from_slice(&bytes)
            .map_err(|e| format!("malformed budget record JSON: {e}"))?;
        verify_record_integrity(&record, workspace_root_hash, scope_key)?;

        let effective_cap = match (record.max_total_tokens, max_total_tokens) {
            (Some(existing), Some(requested)) => Some(existing.min(requested)),
            (Some(existing), None) => Some(existing),
            (None, Some(requested)) => Some(requested),
            (None, None) => None,
        };
        if effective_cap != record.max_total_tokens {
            record.max_total_tokens = effective_cap;
            if let Some(cap) = effective_cap
                && record.known_spent_floor >= cap
                && record.stop_reason.is_none()
            {
                record.stop_reason = Some("budget_token_limit_exceeded".to_string());
            }
            self.save_atomic(&mut record)?;
        }
        Ok(record)
    }

    /// Recompute `record_sha256` (excluding itself) and persist the record atomically.
    pub fn save_atomic(&self, record: &mut PersistedBudgetRecord) -> Result<String, String> {
        validate_scope(&record.workspace_root_hash, &record.scope_key)?;
        record.schema_version = BUDGET_STORE_SCHEMA_VERSION;
        let digest = compute_record_sha256(record)?;
        record.record_sha256 = digest.clone();
        let path = self.budget_path(&record.workspace_root_hash, &record.scope_key);
        let bytes = serde_json::to_vec_pretty(record)
            .map_err(|e| format!("serialize budget record: {e}"))?;
        write_atomic(&path, &bytes)?;
        Ok(digest)
    }

    /// Load a durable budget record, construct a [`PhaseBudgetLedger`], and attach an atomic
    /// persist hook so every reserve/settle/abort immediately survives restarts.
    pub fn load_ledger(
        &self,
        workspace_root_hash: &str,
        scope_key: &str,
        max_total_tokens: Option<u64>,
        require_hard_cap: bool,
        capability: BudgetEnforcementCapability,
    ) -> Result<(PhaseBudgetLedger, PersistedBudgetRecord), String> {
        let record = self.load_or_init(workspace_root_hash, scope_key, max_total_tokens)?;
        let restored = LedgerRestoreState {
            max_total_tokens: record.max_total_tokens,
            known_spent_floor: record.known_spent_floor,
            failed_attempts_tokens: record.failed_attempts_tokens,
            usage_complete: record.usage_complete,
            unknown_reason: record.unknown_reason.clone(),
            active_reservations: record.active_reservations.clone(),
            settled_calls: record.settled_calls.clone(),
            stop_reason: record.stop_reason.clone(),
            events: record.events.clone(),
        };
        let ledger = PhaseBudgetLedger::from_restored(restored, require_hard_cap, capability);
        let store = self.clone();
        let ws = workspace_root_hash.to_owned();
        let scope = scope_key.to_owned();
        ledger.set_persist_hook(move |state| {
            let _ = store.save_ledger_state(&ws, &scope, state);
        });
        Ok((ledger, record))
    }

    /// Persist a [`LedgerRestoreState`] snapshot atomically into this store.
    pub fn save_ledger_state(
        &self,
        workspace_root_hash: &str,
        scope_key: &str,
        state: &LedgerRestoreState,
    ) -> Result<(), String> {
        let mut record = PersistedBudgetRecord {
            schema_version: BUDGET_STORE_SCHEMA_VERSION,
            workspace_root_hash: workspace_root_hash.to_owned(),
            scope_key: scope_key.to_owned(),
            max_total_tokens: state.max_total_tokens,
            known_spent_floor: state.known_spent_floor,
            failed_attempts_tokens: state.failed_attempts_tokens,
            usage_complete: state.usage_complete,
            unknown_reason: state.unknown_reason.clone(),
            active_reservations: state.active_reservations.clone(),
            settled_calls: state.settled_calls.clone(),
            stop_reason: state.stop_reason.clone(),
            events: state.events.clone(),
            record_sha256: String::new(),
        };
        self.save_atomic(&mut record).map(|_| ())
    }

    fn budget_path(&self, workspace_root_hash: &str, scope_key: &str) -> PathBuf {
        let scope_sha256 = sha256_hex(format!("{workspace_root_hash}\0{scope_key}").as_bytes());
        self.journal_dir
            .join("budgets")
            .join(format!("{scope_sha256}.budget.json"))
    }
}

/// Validate a completed call's usage sample, rejecting incomplete/conflicting or bogus zero usage.
///
/// Returns `(known_floor_tokens, is_complete, reason_code)`.
pub fn validate_completed_call_usage(
    sample: &UsageSample,
    output_nonempty: bool,
) -> (u64, bool, Option<&'static str>) {
    let (floor, is_complete) = evaluate_usage_sample(sample);
    if !is_complete {
        return (floor, false, Some("incomplete_or_conflicting_usage"));
    }
    if output_nonempty && floor == 0 {
        return (0, false, Some("zero_claimed_without_complete_metering"));
    }
    (floor, true, None)
}

fn validate_scope(workspace_root_hash: &str, scope_key: &str) -> Result<(), String> {
    if workspace_root_hash.trim().is_empty() {
        return Err("workspace_root_hash must not be empty".into());
    }
    if scope_key.trim().is_empty() {
        return Err("scope_key must not be empty".into());
    }
    Ok(())
}

fn verify_record_integrity(
    record: &PersistedBudgetRecord,
    expected_workspace_root_hash: &str,
    expected_scope_key: &str,
) -> Result<(), String> {
    if record.schema_version != BUDGET_STORE_SCHEMA_VERSION {
        return Err(format!(
            "unsupported budget record schema version {}",
            record.schema_version
        ));
    }
    if record.workspace_root_hash != expected_workspace_root_hash {
        return Err("budget record belongs to a different workspace".into());
    }
    if record.scope_key != expected_scope_key {
        return Err("budget record scope_key mismatch".into());
    }
    let expected_sha = compute_record_sha256(record)?;
    if record.record_sha256.is_empty() || record.record_sha256 != expected_sha {
        return Err("budget record sha256 integrity check failed".into());
    }
    Ok(())
}

fn compute_record_sha256(record: &PersistedBudgetRecord) -> Result<String, String> {
    let mut value =
        serde_json::to_value(record).map_err(|e| format!("convert budget record: {e}"))?;
    if let Some(obj) = value.as_object_mut() {
        obj.remove("recordSha256");
    }
    let canonical = canonicalize_json(&value);
    let bytes = serde_json::to_vec(&canonical)
        .map_err(|e| format!("encode canonical budget record: {e}"))?;
    Ok(sha256_hex(&bytes))
}

fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut sorted: BTreeMap<&str, Value> = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k.as_str(), canonicalize_json(v));
            }
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k.to_owned(), v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        other => other.clone(),
    }
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| "budget path has no parent directory".to_string())?;
    fs::create_dir_all(parent).map_err(|e| format!("create budget dir: {e}"))?;
    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| "budget path has invalid file name".to_string())?;
    let tmp_path = parent.join(format!("{file_name}.tmp.{}", Uuid::new_v4()));

    let write_res = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("write temp budget record: {err}"));
    }
    if let Err(err) = fs::rename(&tmp_path, target) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("replace budget record atomically: {err}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_or_init_preserves_state_and_only_tightens_cap() {
        let dir = tempfile::tempdir().unwrap();
        let store = BudgetStore::new(dir.path().to_path_buf());

        let mut rec = store.load_or_init("ws1", "run-1", Some(1000)).unwrap();
        rec.known_spent_floor = 600;
        rec.failed_attempts_tokens = 150;
        rec.usage_complete = false;
        rec.unknown_reason = Some("stream_aborted".into());
        rec.active_reservations.insert("c2".into(), 200);
        rec.settled_calls.insert("c1".into());
        store.save_atomic(&mut rec).unwrap();

        let raised = store.load_or_init("ws1", "run-1", Some(5000)).unwrap();
        assert_eq!(raised.max_total_tokens, Some(1000));
        assert_eq!(raised.known_spent_floor, 600);
        assert_eq!(raised.failed_attempts_tokens, 150);
        assert!(!raised.usage_complete);
        assert_eq!(raised.unknown_reason.as_deref(), Some("stream_aborted"));
        assert_eq!(raised.active_reservations.get("c2"), Some(&200));
        assert!(raised.settled_calls.contains("c1"));

        let unlimited = store.load_or_init("ws1", "run-1", None).unwrap();
        assert_eq!(unlimited.max_total_tokens, Some(1000));

        let tightened = store.load_or_init("ws1", "run-1", Some(500)).unwrap();
        assert_eq!(tightened.max_total_tokens, Some(500));
        assert_eq!(
            tightened.stop_reason.as_deref(),
            Some("budget_token_limit_exceeded")
        );
    }

    #[test]
    fn load_or_init_fails_closed_on_tamper_and_workspace_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let store = BudgetStore::new(dir.path().to_path_buf());
        let mut rec = store.load_or_init("ws-a", "scope-1", Some(800)).unwrap();
        rec.known_spent_floor = 250;
        store.save_atomic(&mut rec).unwrap();

        let ws_b = store.load_or_init("ws-b", "scope-1", Some(800)).unwrap();
        assert_eq!(ws_b.known_spent_floor, 0);

        let path = store.budget_path("ws-a", "scope-1");
        let raw = fs::read_to_string(&path).unwrap().replace("250", "0");
        fs::write(&path, raw).unwrap();
        assert!(store.load_or_init("ws-a", "scope-1", Some(800)).is_err());
    }

    #[test]
    fn validate_completed_call_usage_rejects_zero_for_nonempty_output() {
        let zero_claimed = UsageSample {
            prompt_tokens: Some(0),
            completion_tokens: Some(0),
            total_tokens: Some(0),
            usage_known: true,
            ..Default::default()
        };
        assert_eq!(
            validate_completed_call_usage(&zero_claimed, true),
            (0, false, Some("zero_claimed_without_complete_metering"))
        );
        assert_eq!(
            validate_completed_call_usage(&zero_claimed, false),
            (0, true, None)
        );

        let incomplete = UsageSample {
            prompt_tokens: Some(42),
            usage_known: true,
            ..Default::default()
        };
        assert_eq!(
            validate_completed_call_usage(&incomplete, true),
            (42, false, Some("incomplete_or_conflicting_usage"))
        );

        let valid = UsageSample {
            prompt_tokens: Some(40),
            completion_tokens: Some(15),
            total_tokens: Some(55),
            usage_known: true,
            ..Default::default()
        };
        assert_eq!(validate_completed_call_usage(&valid, true), (55, true, None));
    }
}
