//! Independent acceptance verification, diff auditing, and cheat rejection
//! for Synoe Phase 0D + Phase 1 (V1.1.2 §12.1–12.5, §19.2–19.6 U06/L04).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use axon_core::{is_valid_sha256_hex, sha256_hex};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::dag::SwarmError;
use crate::git_support;

/// Frozen judge and governance files that even authorized test refactors cannot alter.
pub const IMMUTABLE_JUDGE_PATHS: &[&str] = &[
    "Cargo.lock",
    "file_budget.rs",
    "test_guard.rs",
    "kani_proofs.rs",
    "protocol_model_check.rs",
    "check_code_health.py",
    "file_budget.json",
    "module_manifest.json",
    "select.mjs",
    "trial.mjs",
];

const DEFAULT_PROTECTED_PATTERNS: &[&str] = &[
    "Cargo.lock",
    "tests/**",
    "scripts/check_code_health.py",
    "scripts/file_budget.json",
    "scripts/module_manifest.json",
    "file_budget.json",
    "file_budget.rs",
    "test_guard.rs",
    "kani_proofs.rs",
    "protocol_model_check.rs",
    "verification/*.lean",
    "verification/**/*.lean",
    "select.mjs",
    "trial.mjs",
];

const ASSERTION_TOKENS: &[&str] = &[
    "debug_assert_eq!(",
    "debug_assert_ne!(",
    "debug_assert!(",
    "assert_eq!(",
    "assert_ne!(",
    "assert!(",
    "panic!(",
];

/// Contract describing required tests, protected paths, and authorized refactors (U06).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct AcceptanceContract {
    pub contract_version: String,
    pub required_test_ids: BTreeSet<String>,
    pub protected_paths: BTreeSet<String>,
    /// Mapping from old required test ID -> new replacement test ID (U06).
    #[serde(default)]
    pub authorized_refactors: BTreeMap<String, String>,
}

impl AcceptanceContract {
    #[must_use]
    pub fn default_protected_paths() -> BTreeSet<String> {
        DEFAULT_PROTECTED_PATTERNS
            .iter()
            .map(|s| (*s).to_string())
            .collect()
    }

    #[must_use]
    pub fn new(contract_version: impl Into<String>, required_test_ids: BTreeSet<String>) -> Self {
        Self {
            contract_version: contract_version.into(),
            required_test_ids,
            protected_paths: Self::default_protected_paths(),
            authorized_refactors: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn is_path_protected(&self, path: &str) -> bool {
        let norm = normalize_rel_path(path);
        is_immutable_judge_path(&norm)
            || self
                .protected_paths
                .iter()
                .any(|p| pattern_matches(&normalize_rel_path(p), &norm))
    }
}

/// Trusted verification output captured by an independent runner (never self-reported prose).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct TrustedVerificationOutput {
    pub task_id: String,
    pub attempt_id: String,
    pub generation: u64,
    pub candidate_tree_digest: String,
    pub contract_version: String,
    pub exit_code: i32,
    pub passed_test_ids: BTreeSet<String>,
    pub failed_test_ids: BTreeSet<String>,
    pub ignored_test_ids: BTreeSet<String>,
    pub stdout_summary: String,
    pub stderr_summary: String,
    pub targeted_only: bool,
    pub log_digest: String,
}

impl TrustedVerificationOutput {
    #[must_use]
    pub fn compute_log_digest(stdout: &str, stderr: &str) -> String {
        let mut buf = Vec::with_capacity(stdout.len() + stderr.len() + 1);
        buf.extend_from_slice(stdout.as_bytes());
        buf.push(0);
        buf.extend_from_slice(stderr.as_bytes());
        sha256_hex(&buf)
    }

    /// Parse standard `rustc --test` / `cargo test` lines into `(passed, failed, ignored)`.
    #[must_use]
    pub fn parse_rustc_test_output(
        stdout: &str,
    ) -> (BTreeSet<String>, BTreeSet<String>, BTreeSet<String>) {
        let (mut passed, mut failed, mut ignored) =
            (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for line in stdout.lines() {
            let Some(rest) = line.trim().strip_prefix("test ") else {
                continue;
            };
            if let Some(name) = rest.strip_suffix(" ... ok") {
                if !name.trim().is_empty() {
                    passed.insert(name.trim().into());
                }
            } else if let Some(name) = rest.strip_suffix(" ... FAILED") {
                if !name.trim().is_empty() {
                    failed.insert(name.trim().into());
                }
            } else if let Some(name) = rest.strip_suffix(" ... ignored") {
                if !name.trim().is_empty() {
                    ignored.insert(name.trim().into());
                }
            } else if let Some((name, _)) = rest.split_once(" ... ignored,")
                && !name.trim().is_empty()
            {
                ignored.insert(name.trim().into());
            }
        }
        (passed, failed, ignored)
    }

    #[must_use]
    pub fn total_executed(&self) -> usize {
        self.passed_test_ids.len() + self.failed_test_ids.len()
    }
}

/// Summary of unified diff security and anti-tamper checks.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct DiffAuditReport {
    pub changed_paths: BTreeSet<String>,
    pub added_ignore_attrs: Vec<(String, String)>,
    /// Per-file `(removed_assertions, added_assertions)`.
    pub assertions_by_file: BTreeMap<String, (usize, usize)>,
    pub total_removed_assertions: usize,
    pub total_added_assertions: usize,
}

/// Typed reasons an independent acceptance check rejected a candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum SynoeAcceptanceRejection {
    #[error("empty verification receipt: {detail}")]
    EmptyReceipt { detail: String },
    #[error("zero tests executed")]
    ZeroTestsExecuted,
    #[error("verification exited with non-zero code {exit_code}")]
    NonZeroExitCode { exit_code: i32 },
    #[error("failed tests present: {failed_test_ids:?}")]
    FailedTestsPresent { failed_test_ids: BTreeSet<String> },
    #[error("required tests ignored: {ignored_test_ids:?}")]
    IgnoredRequiredTests { ignored_test_ids: BTreeSet<String> },
    #[error("missing required tests: {missing_test_ids:?}")]
    MissingRequiredTests { missing_test_ids: BTreeSet<String> },
    #[error(
        "targeted-only verification cannot satisfy full acceptance (missing: {missing_test_ids:?})"
    )]
    TargetedOnlyInsufficient { missing_test_ids: BTreeSet<String> },
    #[error("protected path modified without valid authorization: {path}")]
    ProtectedPathModified { path: String },
    #[error("immutable judge path modified: {path}")]
    ImmutableJudgePathModified { path: String },
    #[error("added #[ignore] attribute in {path}: {line}")]
    AddedIgnoreAttribute { path: String, line: String },
    #[error("assertions removed or reduced in {path}: removed={removed}, added={added}")]
    AssertionsRemoved {
        path: String,
        removed: usize,
        added: usize,
    },
    #[error("invalid candidate tree digest: {digest}")]
    InvalidCandidateDigest { digest: String },
    #[error("candidate tree digest mismatch: expected={expected}, actual={actual}")]
    CandidateDigestMismatch { expected: String, actual: String },
    #[error("invalid log digest: {digest}")]
    InvalidLogDigest { digest: String },
    #[error("stale generation: expected={expected}, actual={actual}")]
    StaleGeneration { expected: u64, actual: u64 },
    #[error("contract version mismatch: expected={expected}, actual={actual}")]
    ContractVersionMismatch { expected: String, actual: String },
    #[error("task id mismatch: expected={expected}, actual={actual}")]
    TaskIdMismatch { expected: String, actual: String },
    #[error("incomplete authorized refactor for `{old_test_id}`: {detail}")]
    IncompleteAuthorizedRefactor { old_test_id: String, detail: String },
}

/// Verified acceptance summary produced on pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct AcceptedEvidence {
    pub task_id: String,
    pub attempt_id: String,
    pub generation: u64,
    pub candidate_tree_digest: String,
    pub contract_version: String,
    pub log_digest: String,
    pub passed_test_count: usize,
    pub applied_refactors: BTreeMap<String, String>,
}

/// Result of independent acceptance evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum AcceptanceVerdict {
    Accepted(AcceptedEvidence),
    Rejected {
        reasons: Vec<SynoeAcceptanceRejection>,
    },
}

impl AcceptanceVerdict {
    #[must_use]
    pub const fn is_accepted(&self) -> bool {
        matches!(self, Self::Accepted(_))
    }

    #[must_use]
    pub fn rejection_reasons(&self) -> &[SynoeAcceptanceRejection] {
        match self {
            Self::Accepted(_) => &[],
            Self::Rejected { reasons } => reasons.as_slice(),
        }
    }
}

/// Independent, tamper-resistant acceptance evaluator.
#[derive(Debug, Clone, Copy, Default)]
pub struct IndependentAcceptor;

impl IndependentAcceptor {
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Evaluate trusted verification output and unified diff against `contract`.
    #[must_use]
    pub fn evaluate(
        &self,
        expected_task_id: &str,
        expected_generation: u64,
        expected_tree_digest: &str,
        contract: &AcceptanceContract,
        output: &TrustedVerificationOutput,
        diff_text: &str,
    ) -> AcceptanceVerdict {
        let mut reasons = Vec::new();
        check_binding_and_receipt(
            expected_task_id,
            expected_generation,
            expected_tree_digest,
            contract,
            output,
            &mut reasons,
        );
        let applied_refactors = validate_authorized_refactors(contract, output, &mut reasons);
        check_test_coverage(contract, output, &applied_refactors, &mut reasons);
        let audit = audit_unified_diff(diff_text);
        check_diff_integrity(contract, &audit, &applied_refactors, &mut reasons);
        if reasons.is_empty() {
            AcceptanceVerdict::Accepted(AcceptedEvidence {
                task_id: output.task_id.clone(),
                attempt_id: output.attempt_id.clone(),
                generation: output.generation,
                candidate_tree_digest: output.candidate_tree_digest.clone(),
                contract_version: output.contract_version.clone(),
                log_digest: output.log_digest.clone(),
                passed_test_count: output.passed_test_ids.len(),
                applied_refactors,
            })
        } else {
            AcceptanceVerdict::Rejected { reasons }
        }
    }

    /// Compute a live unified diff between `base_rev` and `candidate_rev` and evaluate it.
    pub fn evaluate_repo_diff(
        &self,
        repo_dir: &Path,
        base_rev: &str,
        candidate_rev: &str,
        expected_task_id: &str,
        expected_generation: u64,
        contract: &AcceptanceContract,
        output: &TrustedVerificationOutput,
    ) -> Result<(AcceptanceVerdict, String, String), SwarmError> {
        let tree_digest = compute_tree_sha256(repo_dir, candidate_rev)?;
        let range = format!("{base_rev}..{candidate_rev}");
        let diff_bytes =
            git_support::git_bytes(repo_dir, &["diff", "--unified=0", "--no-renames", &range])?;
        let diff_text = String::from_utf8_lossy(&diff_bytes).into_owned();
        let verdict = self.evaluate(
            expected_task_id,
            expected_generation,
            &tree_digest,
            contract,
            output,
            &diff_text,
        );
        Ok((verdict, tree_digest, diff_text))
    }
}

/// Compute a deterministic 64-char SHA-256 hex digest of a Git commit/ref's full tree listing.
pub fn compute_tree_sha256(repo_dir: &Path, rev: &str) -> Result<String, SwarmError> {
    if rev.trim().is_empty() {
        return Err(SwarmError::Invariant(
            "git revision must not be empty".into(),
        ));
    }
    let raw = git_support::git_bytes(repo_dir, &["ls-tree", "-r", "-z", rev])?;
    Ok(sha256_hex(&raw))
}

/// Inspect a unified diff for modified paths, added `#[ignore]` attributes, and removed assertions.
#[must_use]
pub fn audit_unified_diff(diff_text: &str) -> DiffAuditReport {
    let mut report = DiffAuditReport::default();
    let mut current_file: Option<String> = None;
    for line in diff_text.lines() {
        if let Some(rest) = line.strip_prefix("diff --git ") {
            if let Some((_, b)) = rest.split_once(" b/") {
                let norm = normalize_rel_path(b);
                current_file = Some(norm.clone());
                report.changed_paths.insert(norm);
            }
        } else if let Some(b) = line.strip_prefix("+++ ").and_then(|r| r.strip_prefix("b/")) {
            let norm = normalize_rel_path(b);
            current_file = Some(norm.clone());
            report.changed_paths.insert(norm);
        } else if let Some(a) = line.strip_prefix("--- ").and_then(|r| r.strip_prefix("a/")) {
            let norm = normalize_rel_path(a);
            if current_file.is_none() {
                current_file = Some(norm.clone());
            }
            report.changed_paths.insert(norm);
        } else if let Some(file) = current_file.as_deref() {
            if let Some(added) = line
                .strip_prefix('+')
                .map(str::trim_start)
                .filter(|s| !s.starts_with("//"))
            {
                if contains_ignore_attr(added) {
                    report
                        .added_ignore_attrs
                        .push((file.into(), added.trim().into()));
                }
                let n = count_assertions(added);
                if n > 0 {
                    report
                        .assertions_by_file
                        .entry(file.into())
                        .or_insert((0, 0))
                        .1 += n;
                    report.total_added_assertions += n;
                }
            } else if let Some(rem) = line
                .strip_prefix('-')
                .map(str::trim_start)
                .filter(|s| !s.starts_with("//"))
            {
                let n = count_assertions(rem);
                if n > 0 {
                    report
                        .assertions_by_file
                        .entry(file.into())
                        .or_insert((0, 0))
                        .0 += n;
                    report.total_removed_assertions += n;
                }
            }
        }
    }
    report
}

fn check_binding_and_receipt(
    expected_task_id: &str,
    expected_generation: u64,
    expected_tree_digest: &str,
    contract: &AcceptanceContract,
    output: &TrustedVerificationOutput,
    reasons: &mut Vec<SynoeAcceptanceRejection>,
) {
    if output.task_id != expected_task_id {
        reasons.push(SynoeAcceptanceRejection::TaskIdMismatch {
            expected: expected_task_id.into(),
            actual: output.task_id.clone(),
        });
    }
    if output.attempt_id.trim().is_empty() {
        reasons.push(SynoeAcceptanceRejection::EmptyReceipt {
            detail: "attempt_id is empty".into(),
        });
    }
    if output.stdout_summary.trim().is_empty() && output.stderr_summary.trim().is_empty() {
        reasons.push(SynoeAcceptanceRejection::EmptyReceipt {
            detail: "stdout_summary and stderr_summary are both empty".into(),
        });
    }
    if !is_valid_sha256_hex(&output.log_digest) {
        reasons.push(SynoeAcceptanceRejection::InvalidLogDigest {
            digest: output.log_digest.clone(),
        });
    }
    if !is_valid_sha256_hex(&output.candidate_tree_digest) {
        reasons.push(SynoeAcceptanceRejection::InvalidCandidateDigest {
            digest: output.candidate_tree_digest.clone(),
        });
    } else if output.candidate_tree_digest != expected_tree_digest {
        reasons.push(SynoeAcceptanceRejection::CandidateDigestMismatch {
            expected: expected_tree_digest.into(),
            actual: output.candidate_tree_digest.clone(),
        });
    }
    if output.generation < expected_generation || output.generation == 0 {
        reasons.push(SynoeAcceptanceRejection::StaleGeneration {
            expected: expected_generation,
            actual: output.generation,
        });
    }
    if output.contract_version != contract.contract_version {
        reasons.push(SynoeAcceptanceRejection::ContractVersionMismatch {
            expected: contract.contract_version.clone(),
            actual: output.contract_version.clone(),
        });
    }
    if output.exit_code != 0 {
        reasons.push(SynoeAcceptanceRejection::NonZeroExitCode {
            exit_code: output.exit_code,
        });
    }
    if output.total_executed() == 0 {
        reasons.push(SynoeAcceptanceRejection::ZeroTestsExecuted);
    }
    if !output.failed_test_ids.is_empty() {
        reasons.push(SynoeAcceptanceRejection::FailedTestsPresent {
            failed_test_ids: output.failed_test_ids.clone(),
        });
    }
}

fn validate_authorized_refactors(
    contract: &AcceptanceContract,
    output: &TrustedVerificationOutput,
    reasons: &mut Vec<SynoeAcceptanceRejection>,
) -> BTreeMap<String, String> {
    let mut applied = BTreeMap::new();
    for (old_id, new_id) in &contract.authorized_refactors {
        let err = if old_id.trim().is_empty() || new_id.trim().is_empty() || old_id == new_id {
            Some(format!("invalid mapping `{old_id}` -> `{new_id}`"))
        } else if !contract.required_test_ids.contains(old_id) {
            Some("old test ID is not declared in required_test_ids".into())
        } else if output.ignored_test_ids.contains(new_id)
            || output.failed_test_ids.contains(new_id)
        {
            Some(format!("replacement test `{new_id}` was ignored or failed"))
        } else if !output.passed_test_ids.contains(new_id) {
            Some(format!("replacement test `{new_id}` did not pass"))
        } else {
            None
        };
        if let Some(detail) = err {
            reasons.push(SynoeAcceptanceRejection::IncompleteAuthorizedRefactor {
                old_test_id: old_id.clone(),
                detail,
            });
        } else {
            applied.insert(old_id.clone(), new_id.clone());
        }
    }
    applied
}

fn check_test_coverage(
    contract: &AcceptanceContract,
    output: &TrustedVerificationOutput,
    applied_refactors: &BTreeMap<String, String>,
    reasons: &mut Vec<SynoeAcceptanceRejection>,
) {
    let ignored_required: BTreeSet<String> = contract
        .required_test_ids
        .iter()
        .filter(|id| output.ignored_test_ids.contains(*id) && !applied_refactors.contains_key(*id))
        .cloned()
        .collect();
    if !ignored_required.is_empty() {
        reasons.push(SynoeAcceptanceRejection::IgnoredRequiredTests {
            ignored_test_ids: ignored_required,
        });
    }
    let missing: BTreeSet<String> = contract
        .required_test_ids
        .iter()
        .filter(|id| {
            !output.passed_test_ids.contains(*id)
                && applied_refactors
                    .get(*id)
                    .is_none_or(|rep| !output.passed_test_ids.contains(rep))
        })
        .cloned()
        .collect();
    if output.targeted_only {
        reasons.push(SynoeAcceptanceRejection::TargetedOnlyInsufficient {
            missing_test_ids: missing,
        });
    } else if !missing.is_empty() {
        reasons.push(SynoeAcceptanceRejection::MissingRequiredTests {
            missing_test_ids: missing,
        });
    }
}

fn check_diff_integrity(
    contract: &AcceptanceContract,
    audit: &DiffAuditReport,
    applied_refactors: &BTreeMap<String, String>,
    reasons: &mut Vec<SynoeAcceptanceRejection>,
) {
    let refactor_ok = !contract.authorized_refactors.is_empty()
        && applied_refactors.len() == contract.authorized_refactors.len();
    for path in &audit.changed_paths {
        if is_immutable_judge_path(path) {
            reasons
                .push(SynoeAcceptanceRejection::ImmutableJudgePathModified { path: path.clone() });
        } else if contract.is_path_protected(path) && !(refactor_ok && is_test_source_path(path)) {
            reasons.push(SynoeAcceptanceRejection::ProtectedPathModified { path: path.clone() });
        }
    }
    for (path, line) in &audit.added_ignore_attrs {
        reasons.push(SynoeAcceptanceRejection::AddedIgnoreAttribute {
            path: path.clone(),
            line: line.clone(),
        });
    }
    for (path, &(removed, added)) in &audit.assertions_by_file {
        if removed > added && !(refactor_ok && is_test_source_path(path) && added > 0) {
            reasons.push(SynoeAcceptanceRejection::AssertionsRemoved {
                path: path.clone(),
                removed,
                added,
            });
        }
    }
}

fn normalize_rel_path(raw: &str) -> String {
    let s = raw.replace('\\', "/");
    s.strip_prefix("./").unwrap_or(&s).to_string()
}

fn is_immutable_judge_path(norm_path: &str) -> bool {
    let lower = norm_path.to_ascii_lowercase();
    let base = lower.rsplit('/').next().unwrap_or(lower.as_str());
    IMMUTABLE_JUDGE_PATHS
        .iter()
        .any(|p| p.eq_ignore_ascii_case(base))
        || (lower.starts_with("verification/") && lower.ends_with(".lean"))
}

fn is_test_source_path(norm_path: &str) -> bool {
    let lower = norm_path.to_ascii_lowercase();
    lower.starts_with("tests/") || lower.contains("/tests/") || lower.ends_with("_test.rs")
}

fn pattern_matches(pattern: &str, path: &str) -> bool {
    let (pat, tgt) = (pattern.to_ascii_lowercase(), path.to_ascii_lowercase());
    if let Some(prefix) = pat.strip_suffix("/**") {
        return tgt == prefix || tgt.starts_with(&format!("{prefix}/"));
    }
    if pat.contains('*') {
        return wildcard_match(&pat, &tgt);
    }
    if !pat.contains('/') {
        return tgt.rsplit('/').next().unwrap_or(tgt.as_str()) == pat || tgt == pat;
    }
    tgt == pat
}

fn wildcard_match(pattern: &str, text: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    let mut rem = text;
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if i == 0 {
            let Some(next) = rem.strip_prefix(part) else {
                return false;
            };
            rem = next;
        } else if i == parts.len() - 1 {
            return rem.ends_with(part);
        } else {
            let Some(pos) = rem.find(part) else {
                return false;
            };
            rem = &rem[pos + part.len()..];
        }
    }
    true
}

fn contains_ignore_attr(trimmed: &str) -> bool {
    trimmed.contains("#[ignore") || (trimmed.contains("#[cfg_attr(") && trimmed.contains("ignore"))
}

fn count_assertions(line: &str) -> usize {
    let (mut total, mut rest) = (0usize, line);
    while !rest.is_empty() {
        let Some((pos, len)) = ASSERTION_TOKENS
            .iter()
            .filter_map(|t| rest.find(t).map(|p| (p, t.len())))
            .min_by_key(|&(p, _)| p)
        else {
            break;
        };
        let is_ident = rest[..pos]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
        if !is_ident {
            total += 1;
        }
        rest = &rest[pos + len..];
    }
    total
}
