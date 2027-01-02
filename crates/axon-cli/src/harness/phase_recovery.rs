//! Durable phase receipt journaling and safe restart recovery.
//!
//! Stores tamper-evident, atomically written receipts outside the Git working tree so restarts
//! can safely replay completed phases, block unknown-acceptance re-execution, and reject corrupt
//! or mismatched phase bindings.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::planner_fault::ReconciliationIdentity;

pub const SCHEMA_VERSION: u32 = 1;
const MAX_PHASE_ID_LEN: usize = 80;
const JOURNAL_DIR_NAME: &str = "axon-phase-journals";

/// Immutable identity tuple binding a persisted receipt to one exact phase invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhaseBinding {
    pub workspace_root_hash: String,
    pub goal_hash: String,
    pub phase_id: String,
    pub base_head: Option<String>,
    pub input_digest: String,
}

/// Persisted lifecycle state of a phase receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhaseJournalState {
    InFlightUnknown,
    Completed,
    Failed,
    Stopped,
}

/// Atomic, integrity-protected receipt persisted outside the workspace working tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedPhaseReceipt {
    pub schema_version: u32,
    pub binding: PhaseBinding,
    pub state: PhaseJournalState,
    pub reconciliation: ReconciliationIdentity,
    pub report: Value,
    pub receipt_sha256: String,
    pub completed_writes: Vec<String>,
}

/// Recovery decision returned before dispatching a phase attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryAction {
    ProceedFresh,
    ReplayCompleted(PersistedPhaseReceipt),
    ReplayTerminal(PersistedPhaseReceipt),
}

/// Hard recovery block preventing unsafe duplicate execution or silent corruption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryBlock {
    CorruptReceipt {
        message: String,
    },
    BindingMismatch {
        mismatched_fields: Vec<String>,
    },
    UnknownAcceptanceBlocked {
        reconciliation: ReconciliationIdentity,
        message: String,
    },
    IoError(String),
}

/// Receipt journal manager backed by atomic file replacement.
#[derive(Debug, Clone)]
pub struct PhaseReceiptJournal {
    journal_dir: PathBuf,
}

impl PhaseReceiptJournal {
    pub fn new(journal_dir: PathBuf) -> Self {
        Self { journal_dir }
    }

    pub fn journal_dir(&self) -> &Path {
        &self.journal_dir
    }

    /// Resolve a journal directory strictly outside the Git working tree.
    ///
    /// Preference order:
    /// 1. `explicit_dir` if provided.
    /// 2. `<git-common-dir>/axon-phase-journals` when `workspace_root` is a Git repo.
    /// 3. `<temp_dir>/axon-phase-journals/<workspace_hash16>`.
    pub fn resolve_journal_dir(workspace_root: &Path, explicit_dir: Option<&Path>) -> PathBuf {
        if let Some(dir) = explicit_dir {
            return dir.to_path_buf();
        }
        if let Some(git_common_dir) = probe_git_common_dir(workspace_root) {
            return git_common_dir.join(JOURNAL_DIR_NAME);
        }
        let canonical = workspace_root
            .canonicalize()
            .unwrap_or_else(|_| workspace_root.to_path_buf());
        let hash = sha256_hex(canonical.to_string_lossy().as_bytes());
        std::env::temp_dir().join(JOURNAL_DIR_NAME).join(&hash[..16])
    }

    /// Inspect existing journal state and decide whether to proceed, replay, or block.
    #[allow(clippy::result_large_err)]
    pub fn begin_attempt(
        &self,
        binding: &PhaseBinding,
        recon: &ReconciliationIdentity,
        allow_retry_after_confirmed_failure: bool,
    ) -> Result<RecoveryAction, RecoveryBlock> {
        validate_phase_id(&binding.phase_id)?;
        let Some(receipt) = self.read_receipt(&binding.phase_id)? else {
            self.write_in_flight(binding, recon)?;
            return Ok(RecoveryAction::ProceedFresh);
        };

        let mismatched_fields = compare_bindings(binding, &receipt.binding);
        if !mismatched_fields.is_empty() {
            return Err(RecoveryBlock::BindingMismatch { mismatched_fields });
        }

        match receipt.state {
            PhaseJournalState::Completed => Ok(RecoveryAction::ReplayCompleted(receipt)),
            PhaseJournalState::InFlightUnknown => Err(RecoveryBlock::UnknownAcceptanceBlocked {
                reconciliation: receipt.reconciliation,
                message: "prior phase attempt is still in flight with unknown acceptance".into(),
            }),
            PhaseJournalState::Failed | PhaseJournalState::Stopped => {
                if is_unknown_acceptance_report(&receipt.report) {
                    return Err(RecoveryBlock::UnknownAcceptanceBlocked {
                        reconciliation: receipt.reconciliation,
                        message: "prior phase attempt has unknown acceptance or incomplete usage"
                            .into(),
                    });
                }
                if allow_retry_after_confirmed_failure {
                    self.write_in_flight(binding, recon)?;
                    Ok(RecoveryAction::ProceedFresh)
                } else {
                    Ok(RecoveryAction::ReplayTerminal(receipt))
                }
            }
        }
    }

    /// Compute and stamp `receipt_sha256`, persist atomically, and return the digest.
    pub fn record_terminal(&self, mut receipt: PersistedPhaseReceipt) -> Result<String, String> {
        validate_phase_id(&receipt.binding.phase_id).map_err(format_recovery_block)?;
        receipt.schema_version = SCHEMA_VERSION;
        let digest = compute_receipt_sha256(&receipt)?;
        receipt.receipt_sha256 = digest.clone();
        let path = self
            .receipt_path(&receipt.binding.phase_id)
            .map_err(format_recovery_block)?;
        let bytes = serde_json::to_vec_pretty(&receipt)
            .map_err(|e| format!("serialize phase receipt: {e}"))?;
        write_atomic(&path, &bytes)?;
        Ok(digest)
    }

    /// Read and integrity-verify a persisted receipt if present.
    #[allow(clippy::result_large_err)]
    pub fn read_receipt(
        &self,
        phase_id: &str,
    ) -> Result<Option<PersistedPhaseReceipt>, RecoveryBlock> {
        let path = self.receipt_path(phase_id)?;
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(RecoveryBlock::IoError(format!("read receipt: {err}"))),
        };
        let receipt: PersistedPhaseReceipt = serde_json::from_slice(&bytes).map_err(|err| {
            RecoveryBlock::CorruptReceipt {
                message: format!("malformed receipt JSON: {err}"),
            }
        })?;
        if receipt.schema_version != SCHEMA_VERSION {
            return Err(RecoveryBlock::CorruptReceipt {
                message: format!("unsupported receipt schema version {}", receipt.schema_version),
            });
        }
        if !Self::verify_integrity(&receipt) {
            return Err(RecoveryBlock::CorruptReceipt {
                message: "receipt sha256 integrity check failed".into(),
            });
        }
        Ok(Some(receipt))
    }

    /// Verify that `receipt.receipt_sha256` matches the canonical digest excluding itself.
    pub fn verify_integrity(receipt: &PersistedPhaseReceipt) -> bool {
        if receipt.schema_version != SCHEMA_VERSION || receipt.receipt_sha256.is_empty() {
            return false;
        }
        compute_receipt_sha256(receipt).is_ok_and(|expected| expected == receipt.receipt_sha256)
    }

    #[allow(clippy::result_large_err)]
    fn receipt_path(&self, phase_id: &str) -> Result<PathBuf, RecoveryBlock> {
        validate_phase_id(phase_id)?;
        Ok(self.journal_dir.join(format!("{phase_id}.receipt.json")))
    }

    #[allow(clippy::result_large_err)]
    fn write_in_flight(
        &self,
        binding: &PhaseBinding,
        recon: &ReconciliationIdentity,
    ) -> Result<(), RecoveryBlock> {
        let receipt = PersistedPhaseReceipt {
            schema_version: SCHEMA_VERSION,
            binding: binding.clone(),
            state: PhaseJournalState::InFlightUnknown,
            reconciliation: recon.clone(),
            report: json!({
                "usageComplete": false,
                "acceptanceState": "unknown"
            }),
            receipt_sha256: String::new(),
            completed_writes: Vec::new(),
        };
        self.record_terminal(receipt)
            .map(|_| ())
            .map_err(RecoveryBlock::IoError)
    }
}

#[allow(clippy::result_large_err)]
fn validate_phase_id(phase_id: &str) -> Result<(), RecoveryBlock> {
    if phase_id.is_empty()
        || phase_id.len() > MAX_PHASE_ID_LEN
        || !phase_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(RecoveryBlock::IoError(
            "invalid phase_id: expected 1..=80 ASCII [A-Za-z0-9_-] characters".into(),
        ));
    }
    Ok(())
}

fn compare_bindings(expected: &PhaseBinding, actual: &PhaseBinding) -> Vec<String> {
    let mut mismatched = Vec::new();
    if expected.workspace_root_hash != actual.workspace_root_hash {
        mismatched.push("workspaceRootHash".to_string());
    }
    if expected.goal_hash != actual.goal_hash {
        mismatched.push("goalHash".to_string());
    }
    if expected.phase_id != actual.phase_id {
        mismatched.push("phaseId".to_string());
    }
    if expected.base_head != actual.base_head {
        mismatched.push("baseHead".to_string());
    }
    if expected.input_digest != actual.input_digest {
        mismatched.push("inputDigest".to_string());
    }
    mismatched
}

fn is_unknown_acceptance_report(report: &Value) -> bool {
    report.get("usageComplete").and_then(Value::as_bool) == Some(false)
        || report.get("acceptanceState").and_then(Value::as_str) == Some("unknown")
        || report.get("acceptance_state").and_then(Value::as_str) == Some("unknown")
}

fn compute_receipt_sha256(receipt: &PersistedPhaseReceipt) -> Result<String, String> {
    let mut value =
        serde_json::to_value(receipt).map_err(|e| format!("convert receipt to value: {e}"))?;
    if let Some(obj) = value.as_object_mut() {
        obj.remove("receiptSha256");
    }
    let canonical = canonicalize_json(&value);
    let bytes =
        serde_json::to_vec(&canonical).map_err(|e| format!("encode canonical receipt: {e}"))?;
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

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| "receipt path has no parent directory".to_string())?;
    fs::create_dir_all(parent).map_err(|e| format!("create journal dir: {e}"))?;
    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| "receipt path has invalid file name".to_string())?;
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
        return Err(format!("write temp receipt: {err}"));
    }
    if let Err(err) = fs::rename(&tmp_path, target) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("replace receipt atomically: {err}"));
    }
    Ok(())
}

fn probe_git_common_dir(workspace_root: &Path) -> Option<PathBuf> {
    let output = Command::new("git")
        .arg("-C")
        .arg(workspace_root)
        .args(["rev-parse", "--git-common-dir"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let raw = String::from_utf8(output.stdout).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = PathBuf::from(trimmed);
    let resolved = if path.is_absolute() {
        path
    } else {
        workspace_root.join(path)
    };
    Some(resolved)
}

fn format_recovery_block(block: RecoveryBlock) -> String {
    match block {
        RecoveryBlock::CorruptReceipt { message } => format!("corrupt receipt: {message}"),
        RecoveryBlock::BindingMismatch { mismatched_fields } => {
            format!("binding mismatch: {}", mismatched_fields.join(", "))
        }
        RecoveryBlock::UnknownAcceptanceBlocked { message, .. } => {
            format!("unknown acceptance blocked: {message}")
        }
        RecoveryBlock::IoError(message) => message,
    }
}
