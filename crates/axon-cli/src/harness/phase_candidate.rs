#![allow(dead_code)]
//! Candidate worktree inspection, acceptability gating, and truthful runtime test evidence.
//!
//! Uses a temporary `GIT_INDEX_FILE` copy outside the worktree so the real `.git/index` and
//! working tree edits are never mutated. Raw host paths and secrets are never emitted.

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use axon_core::sha256_hex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

const GIT_ID: &str = "axon-candidate";
const GIT_EMAIL: &str = "axon-candidate@local";
const GIT_DATE: &str = "1700000000 +0000";
const MAX_SUMMARY_CHARS: usize = 160;
const REDACTED_TEXT: &str = "diagnostic details redacted";

/// Serializable summary of a candidate Git worktree snapshot against an expected base HEAD.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateArtifact {
    pub base_head: String,
    pub candidate_commit: Option<String>,
    pub candidate_tree: Option<String>,
    pub diff_sha256: Option<String>,
    pub diff_bytes: u64,
    pub changed_files: Vec<String>,
    pub worktree_fingerprint: String,
    pub has_changes: bool,
    pub acceptable_for_preaccept: bool,
    pub rejection_reasons: Vec<String>,
}

/// Truthful evidence record for a single verification or runtime check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestEvidenceItem {
    pub source: String,
    pub name: String,
    pub status: String,
    pub exit_code: Option<i32>,
    pub collected: u64,
    pub passed: u64,
    pub failed: u64,
    pub skipped: u64,
    pub truncated: bool,
    pub evidence_sha256: Option<String>,
    pub summary: String,
}

/// Aggregated summary of runtime check evidence items.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestEvidenceSummary {
    pub items: Vec<TestEvidenceItem>,
    pub total_collected: u64,
    pub total_passed: u64,
    pub total_failed: u64,
    pub all_passed: bool,
    pub has_unverified_items: bool,
}

#[derive(Debug)]
struct TempIndexGuard {
    path: PathBuf,
}

impl TempIndexGuard {
    fn create(existing_index: Option<&Path>) -> Result<Self, String> {
        let path = std::env::temp_dir().join(format!("axon-cand-idx-{}.tmp", Uuid::new_v4()));
        OpenOptions::new().write(true).create_new(true).open(&path)
            .map_err(|_| "cannot create temp index".to_string())?;
        let guard = Self { path };
        if let Some(src) = existing_index && src.is_file() {
            fs::copy(src, &guard.path).map_err(|_| "cannot copy git index".to_string())?;
        }
        Ok(guard)
    }
}

impl Drop for TempIndexGuard {
    fn drop(&mut self) { let _ = fs::remove_file(&self.path); }
}

fn is_valid_commit_hex(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn fingerprint_path(path: &Path) -> String { sha256_hex(path.to_string_lossy().as_bytes()) }

fn normalize_rel_path(raw: &str) -> String {
    let r = raw.trim().replace('\\', "/");
    r.strip_prefix("./").unwrap_or(&r).to_ascii_lowercase()
}

fn is_within_allowed_owned(changed: &str, allowed_norm: &[String]) -> bool {
    let norm = changed.trim().replace('\\', "/");
    let safe = !norm.is_empty() && !norm.starts_with('/') && !norm.contains([':', '\0'])
        && !norm.split('/').any(|s| s.is_empty() || s == "." || s == "..");
    if !safe || allowed_norm.is_empty() { return false; }
    let key = normalize_rel_path(changed);
    allowed_norm.iter().any(|o| if o.ends_with('/') { key.starts_with(o.as_str()) } else { key == *o })
}

fn git_path_arg(path: &Path) -> Result<String, String> {
    let raw = path.to_str().ok_or_else(|| "non utf-8 path".to_string())?;
    if !cfg!(windows) { return Ok(raw.to_owned()); }
    Ok(raw.strip_prefix(r"\\?\UNC\").map_or_else(
        || raw.strip_prefix(r"\\?\").unwrap_or(raw).to_owned(),
        |t| format!(r"\\{t}"),
    ))
}

fn run_git_bytes(wt: &Path, idx: Option<&Path>, commit_env: bool, args: &[&str]) -> Result<Vec<u8>, String> {
    let mut cmd = Command::new("git");
    axon_store::worktree_git::hide_console_window(&mut cmd);
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().to_ascii_uppercase().starts_with("GIT_") { cmd.env_remove(k); }
    }
    cmd.current_dir(git_path_arg(wt)?)
        .env("GIT_TERMINAL_PROMPT", "0").env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1").env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_NO_REPLACE_OBJECTS", "1");
    if let Some(p) = idx { cmd.env("GIT_INDEX_FILE", git_path_arg(p)?); }
    if commit_env {
        cmd.env("GIT_AUTHOR_NAME", GIT_ID).env("GIT_AUTHOR_EMAIL", GIT_EMAIL)
            .env("GIT_AUTHOR_DATE", GIT_DATE).env("GIT_COMMITTER_NAME", GIT_ID)
            .env("GIT_COMMITTER_EMAIL", GIT_EMAIL).env("GIT_COMMITTER_DATE", GIT_DATE);
    }
    let out = cmd
        .args(["-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false",
               "-c", "submodule.recurse=false", "-c", "core.untrackedCache=false"])
        .args(args).stdin(Stdio::null()).output().map_err(|_| "git_launch_failed".to_string())?;
    if !out.status.success() { return Err("git_command_failed".to_string()); }
    Ok(out.stdout)
}

fn run_git_utf8(wt: &Path, idx: Option<&Path>, commit_env: bool, args: &[&str]) -> Result<String, String> {
    String::from_utf8(run_git_bytes(wt, idx, commit_env, args)?).map_err(|_| "git_invalid_utf8".into())
}

fn push_unique(reasons: &mut Vec<String>, code: &str) {
    if !reasons.iter().any(|r| r == code) { reasons.push(code.to_owned()); }
}

fn rejected(base_head: &str, fp: String, reason: &str) -> CandidateArtifact {
    CandidateArtifact {
        base_head: base_head.to_ascii_lowercase(), candidate_commit: None, candidate_tree: None,
        diff_sha256: None, diff_bytes: 0, changed_files: Vec::new(), worktree_fingerprint: fp,
        has_changes: false, acceptable_for_preaccept: false, rejection_reasons: vec![reason.into()],
    }
}

fn resolve_git_index_path(worktree: &Path) -> Option<PathBuf> {
    let raw = run_git_utf8(worktree, None, false, &["rev-parse", "--git-path", "index"]).ok()?;
    let trimmed = raw.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() { return None; }
    let p = PathBuf::from(trimmed);
    Some(if p.is_absolute() { p } else { worktree.join(p) })
}

fn capture_temp_snapshot(canon: &Path, idx: &Path, expected: &str) -> Result<(String, Vec<String>, Vec<u8>), String> {
    run_git_bytes(canon, Some(idx), false, &["read-tree", expected])?;
    run_git_bytes(canon, Some(idx), false, &["add", "--all"])?;
    let tree = run_git_utf8(canon, Some(idx), false, &["write-tree"])?.trim().to_ascii_lowercase();
    let names = run_git_utf8(canon, Some(idx), false, &["diff", "--cached", "--name-only", "-z", "--no-renames", expected])?;
    let diff = run_git_bytes(canon, Some(idx), false, &["diff", "--cached", "--binary", "--full-index", "--no-ext-diff", "--no-textconv", expected])?;
    let files: BTreeSet<String> = names.split('\0').map(str::trim).filter(|s| !s.is_empty()).map(|s| s.replace('\\', "/")).collect();
    Ok((tree, files.into_iter().collect(), diff))
}

/// Inspect a candidate Git worktree without modifying its real index or working tree.
///
/// When changes are present, `git commit-tree` writes an unreachable commit object into the
/// repository object database without updating any ref, index, or working tree file.
pub fn inspect_worktree_candidate(worktree_path: &Path, expected_base_head: &str, allowed_owned: &[String]) -> CandidateArtifact {
    let expected = expected_base_head.trim().to_ascii_lowercase();
    let initial_fp = fingerprint_path(worktree_path);
    if !is_valid_commit_hex(&expected) { return rejected(&expected, initial_fp, "base_head_mismatch"); }
    if !worktree_path.is_dir() { return rejected(&expected, initial_fp, "git_inspect_failed"); }
    let Ok(canon) = worktree_path.canonicalize() else { return rejected(&expected, initial_fp, "git_inspect_failed"); };
    let fp = fingerprint_path(&canon);
    let Ok(head) = run_git_utf8(&canon, None, false, &["rev-parse", "--verify", "HEAD^{commit}"]) else {
        return rejected(&expected, fp, "git_inspect_failed");
    };
    if head.trim().to_ascii_lowercase() != expected { return rejected(&expected, fp, "base_head_mismatch"); }
    let Ok(temp_idx) = TempIndexGuard::create(resolve_git_index_path(&canon).as_deref()) else {
        return rejected(&expected, fp, "git_inspect_failed");
    };
    let Ok((tree, changed_files, diff_raw)) = capture_temp_snapshot(&canon, &temp_idx.path, &expected) else {
        return rejected(&expected, fp, "git_inspect_failed");
    };
    let diff_bytes = diff_raw.len() as u64;
    let has_changes = !changed_files.is_empty() && diff_bytes > 0;
    let diff_sha256 = has_changes.then(|| sha256_hex(&diff_raw));
    let mut rejection_reasons = Vec::new();
    let candidate_commit = if has_changes {
        let allowed_norm: Vec<String> = allowed_owned.iter().map(|p| normalize_rel_path(p)).filter(|p| !p.is_empty()).collect();
        if changed_files.iter().any(|f| !is_within_allowed_owned(f, &allowed_norm)) {
            push_unique(&mut rejection_reasons, "out_of_bounds_file");
        }
        match run_git_utf8(&canon, Some(&temp_idx.path), true, &["commit-tree", &tree, "-p", &expected, "-m", "axon candidate snapshot"]) {
            Ok(out) if is_valid_commit_hex(out.trim()) => Some(out.trim().to_ascii_lowercase()),
            _ => { push_unique(&mut rejection_reasons, "git_inspect_failed"); None }
        }
    } else {
        push_unique(&mut rejection_reasons, "empty_worktree");
        None
    };
    let candidate_tree = is_valid_commit_hex(&tree).then_some(tree);
    if candidate_tree.is_none() { push_unique(&mut rejection_reasons, "git_inspect_failed"); }
    let acceptable_for_preaccept = rejection_reasons.is_empty() && has_changes
        && candidate_tree.is_some() && candidate_commit.is_some() && diff_sha256.is_some();
    CandidateArtifact {
        base_head: expected, candidate_commit, candidate_tree, diff_sha256, diff_bytes,
        changed_files, worktree_fingerprint: fp, has_changes, acceptable_for_preaccept, rejection_reasons,
    }
}

fn flag_true(obj: &Value, key: &str) -> bool { obj.get(key).and_then(Value::as_bool) == Some(true) }

fn lookup_plan_entry<'a>(report: &'a Value, task_id: &str) -> Option<&'a Value> {
    report.get("plan")?.as_array()?.iter().find(|p| p.get("taskId").and_then(Value::as_str) == Some(task_id))
}

fn task_role(report: &Value, task: &Value) -> String {
    let tid = task.get("taskId").and_then(Value::as_str).unwrap_or("");
    task.get("role").and_then(Value::as_str)
        .or_else(|| lookup_plan_entry(report, tid).and_then(|p| p.get("role")).and_then(Value::as_str))
        .unwrap_or("").to_ascii_lowercase()
}

fn scan_integrity_flags(obj: &Value, receipt: Option<&Value>) -> (bool, bool, bool) {
    let truncated = flag_true(obj, "truncated") || flag_true(obj, "fullTextTruncated")
        || receipt.is_some_and(|r| flag_true(r, "truncated") || flag_true(r, "fullTextTruncated"));
    let model_mm = flag_true(obj, "modelMismatch") || receipt.is_some_and(|r| flag_true(r, "modelMismatch"));
    let role_mm = flag_true(obj, "roleMismatch") || receipt.is_some_and(|r| flag_true(r, "roleMismatch"));
    (truncated, model_mm, role_mm)
}

fn check_writer_task_fields(report: &Value, task: &Value, receipt: Option<&Value>, reasons: &mut Vec<String>) {
    let tid = task.get("taskId").and_then(Value::as_str).unwrap_or("");
    let wt_changes = receipt.and_then(|r| r.get("worktree")).or_else(|| task.get("worktree"))
        .and_then(|w| w.get("hasChanges")).and_then(Value::as_bool);
    let changed = receipt.and_then(|r| r.get("changedFiles")).or_else(|| task.get("changedFiles"))
        .and_then(Value::as_array);
    let Some(changed) = changed.filter(|c| wt_changes != Some(false) && !c.is_empty()) else {
        push_unique(reasons, "writer_empty_changes");
        return;
    };
    let owned: Vec<String> = task.get("ownedFiles").or_else(|| receipt.and_then(|r| r.get("ownedFiles")))
        .or_else(|| lookup_plan_entry(report, tid).and_then(|p| p.get("ownedFiles")))
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).map(normalize_rel_path).collect())
        .unwrap_or_default();
    if changed.iter().any(|e| !e.as_str().is_some_and(|p| is_within_allowed_owned(p, &owned))) {
        push_unique(reasons, "writer_out_of_bounds_file");
    }
}

/// Fail-closed acceptability gate over a phase report and optional candidate artifact.
pub fn evaluate_phase_acceptability(report: &Value, candidate: Option<&CandidateArtifact>) -> (bool, Vec<String>) {
    let mut reasons = Vec::new();
    if report.get("status").and_then(Value::as_str) != Some("completed") {
        push_unique(&mut reasons, "phase_status_not_completed");
    }
    if report.get("usageComplete").and_then(Value::as_bool) != Some(true) {
        push_unique(&mut reasons, "usage_incomplete");
    }
    let (rt, rm, rr) = scan_integrity_flags(report, None);
    if rt { push_unique(&mut reasons, "truncated_output_or_receipt"); }
    if rm { push_unique(&mut reasons, "model_mismatch"); }
    if rr { push_unique(&mut reasons, "role_mismatch"); }
    let mut has_writer = false;
    match report.get("tasks").and_then(Value::as_array) {
        Some(tasks) if !tasks.is_empty() => {
            for task in tasks {
                let status = task.get("status").and_then(Value::as_str).unwrap_or("");
                if status != "completed" {
                    push_unique(&mut reasons, "task_not_completed");
                    if status == "needs_evidence" { push_unique(&mut reasons, "task_needs_evidence"); }
                }
                let receipt = task.get("receipt");
                let (t, m, r) = scan_integrity_flags(task, receipt);
                if t { push_unique(&mut reasons, "truncated_output_or_receipt"); }
                if m { push_unique(&mut reasons, "model_mismatch"); }
                if r { push_unique(&mut reasons, "role_mismatch"); }
                if task_role(report, task) == "writer" {
                    has_writer = true;
                    check_writer_task_fields(report, task, receipt, &mut reasons);
                }
            }
        }
        _ => push_unique(&mut reasons, "empty_phase_tasks"),
    }
    if has_writer && candidate.is_none() { push_unique(&mut reasons, "missing_candidate_artifact"); }
    if let Some(c) = candidate && !c.acceptable_for_preaccept {
        if c.rejection_reasons.is_empty() { push_unique(&mut reasons, "candidate_not_acceptable"); }
        else { for r in &c.rejection_reasons { push_unique(&mut reasons, r); } }
    }
    (reasons.is_empty(), reasons)
}

fn sanitize_summary(raw: &str) -> String {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_SUMMARY_CHARS
        || trimmed.bytes().any(|b| b < 0x20 || b == 0x7f)
        || ["sk-", "secret_", "bearer ", ":\\"].iter().any(|m| lower.contains(m))
    {
        REDACTED_TEXT.to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn make_evidence_item(
    source: &str, name: &str, status: &str, counts: (u64, u64, u64, u64),
    truncated: bool, evidence_sha256: Option<String>, summary: &str,
) -> TestEvidenceItem {
    let (collected, passed, failed, skipped) = counts;
    TestEvidenceItem {
        source: source.into(), name: name.into(), status: status.into(), exit_code: None,
        collected, passed, failed, skipped, truncated, evidence_sha256,
        summary: sanitize_summary(summary),
    }
}

fn writer_evidence_item(has_writer: bool, candidate: Option<&CandidateArtifact>, reasons: &[String]) -> TestEvidenceItem {
    if !has_writer && candidate.is_none() {
        return make_evidence_item("not_run", "writer_scope_and_candidate", "not_run", (0, 0, 0, 0), false, None, "no writer tasks in phase");
    }
    let scope_failed = reasons.iter().any(|r| {
        r.starts_with("writer_") || matches!(r.as_str(), "out_of_bounds_file" | "empty_worktree" | "missing_candidate_artifact")
    });
    let ok = candidate.is_some_and(|c| c.acceptable_for_preaccept) && !scope_failed;
    let msg = if ok { "candidate diff captured within ownedFiles" } else { "candidate missing, empty, or out of ownedFiles bounds" };
    make_evidence_item("real_process", "writer_scope_and_candidate", if ok { "passed" } else { "failed" },
        (1, u64::from(ok), u64::from(!ok), 0), false, candidate.and_then(|c| c.diff_sha256.clone()), msg)
}

/// Build truthful runtime test/check evidence from a phase report and candidate artifact.
pub fn build_runtime_test_evidence(
    report: &Value, candidate: Option<&CandidateArtifact>, acceptability_reasons: &[String],
) -> TestEvidenceSummary {
    let tasks = report.get("tasks").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
    let (mut completed, mut failed, mut skipped) = (0u64, 0u64, 0u64);
    let (mut any_trunc, mut any_mm, _) = scan_integrity_flags(report, None);
    let (mut any_needs_ev, mut has_writer) = (false, false);
    for task in tasks {
        match task.get("status").and_then(Value::as_str).unwrap_or("") {
            "completed" => completed += 1,
            "blocked" | "stopped" | "skipped" => skipped += 1,
            "needs_evidence" => { any_needs_ev = true; failed += 1; }
            _ => failed += 1,
        }
        let (t, m, r) = scan_integrity_flags(task, task.get("receipt"));
        any_trunc |= t;
        any_mm |= m || r;
        has_writer |= task_role(report, task) == "writer";
    }
    let count = tasks.len() as u64;
    let src = if count > 0 { "real_process" } else { "not_run" };
    let phase_ok = count > 0 && completed == count && !any_trunc && !any_mm;
    let phase_item = make_evidence_item(src, "phase_tasks", if count == 0 { "not_run" } else if phase_ok { "passed" } else { "failed" },
        (count, completed, failed, skipped), any_trunc, None,
        &format!("{completed}/{count} phase tasks completed ({failed} failed, {skipped} skipped)"));
    let cite_ok = count > 0 && !any_trunc && !any_mm && !any_needs_ev;
    let cite_msg = if cite_ok { "no truncation, mismatch, or needs_evidence flags" }
        else if count == 0 { "no phase tasks executed" }
        else { "receipt integrity check flagged truncation, mismatch, or needs_evidence" };
    let cite_item = make_evidence_item(src, "evidence_citations", if count == 0 { "not_run" } else if cite_ok { "passed" } else { "failed" },
        (count, if cite_ok { count } else { 0 }, u64::from(count > 0 && !cite_ok), 0), any_trunc, None, cite_msg);
    let writer_item = writer_evidence_item(has_writer, candidate, acceptability_reasons);
    let usage_ok = report.get("usageComplete").and_then(Value::as_bool) == Some(true);
    let usage_item = make_evidence_item("real_process", "usage_completeness", if usage_ok { "passed" } else { "failed" },
        (1, u64::from(usage_ok), u64::from(!usage_ok), 0), false, None,
        if usage_ok { "token usage accounting reported complete" } else { "token usage accounting incomplete" });
    let items = vec![phase_item, cite_item, writer_item, usage_item];
    let total_collected: u64 = items.iter().map(|i| i.collected).sum();
    let total_passed: u64 = items.iter().map(|i| i.passed).sum();
    let total_failed: u64 = items.iter().map(|i| i.failed).sum();
    let has_unverified_items = items.iter().any(|i| i.source != "real_process" || i.status == "not_run" || i.truncated)
        || !acceptability_reasons.is_empty() || candidate.is_none();
    let all_passed = total_collected > 0 && total_failed == 0 && total_passed == total_collected
        && acceptability_reasons.is_empty() && items.iter().all(|i| !i.truncated && i.status != "failed" && i.status != "blocked");
    TestEvidenceSummary { items, total_collected, total_passed, total_failed, all_passed, has_unverified_items }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn init_temp_repo() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().expect("tempdir");
        let run = |args: &[&str]| {
            let status = Command::new("git").current_dir(dir.path()).args(args)
                .env("GIT_AUTHOR_NAME", "test").env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "test").env("GIT_COMMITTER_EMAIL", "test@local")
                .stdout(Stdio::null()).stderr(Stdio::null()).status().expect("git");
            assert!(status.success(), "git {args:?} failed");
        };
        run(&["init"]);
        fs::write(dir.path().join("a.rs"), "pub fn a() -> i32 { 1 }\n").expect("write");
        run(&["add", "a.rs"]);
        run(&["commit", "-m", "init"]);
        let out = Command::new("git").current_dir(dir.path()).args(["rev-parse", "--verify", "HEAD^{commit}"]).output().expect("rev-parse");
        (dir, String::from_utf8(out.stdout).expect("utf8").trim().to_owned())
    }

    #[test]
    fn inspect_empty_and_edited_worktree_without_mutating_real_index() {
        let (dir, head) = init_temp_repo();
        let empty = inspect_worktree_candidate(dir.path(), &head, &["a.rs".into()]);
        assert!(!empty.has_changes && !empty.acceptable_for_preaccept);
        assert!(empty.rejection_reasons.contains(&"empty_worktree".to_string()));
        assert!(!empty.worktree_fingerprint.contains(':'));
        let index_path = dir.path().join(".git").join("index");
        let before = fs::read(&index_path).expect("read index");
        fs::write(dir.path().join("a.rs"), "pub fn a() -> i32 { 2 }\n").expect("edit");
        let edited = inspect_worktree_candidate(dir.path(), &head, &["a.rs".into()]);
        assert!(edited.has_changes && edited.acceptable_for_preaccept);
        assert!(edited.candidate_commit.is_some() && edited.candidate_tree.is_some() && edited.diff_sha256.is_some());
        assert_eq!(edited.changed_files, vec!["a.rs"]);
        assert_eq!(before, fs::read(&index_path).expect("read index after"));
    }

    #[test]
    fn inspect_rejects_out_of_bounds_and_base_head_mismatch() {
        let (dir, head) = init_temp_repo();
        fs::write(dir.path().join("b.rs"), "pub fn b() {}\n").expect("write");
        let oob = inspect_worktree_candidate(dir.path(), &head, &["a.rs".into()]);
        assert!(!oob.acceptable_for_preaccept);
        assert!(oob.rejection_reasons.contains(&"out_of_bounds_file".to_string()));
        let mismatch = inspect_worktree_candidate(dir.path(), &"0".repeat(40), &["b.rs".into()]);
        assert!(!mismatch.acceptable_for_preaccept);
        assert!(mismatch.rejection_reasons.contains(&"base_head_mismatch".to_string()));
    }

    #[test]
    fn inspect_supports_linked_worktree_git_file() {
        let (dir, head) = init_temp_repo();
        let wt_parent = tempfile::tempdir().expect("wt parent");
        let wt_path = wt_parent.path().join("linked");
        let status = Command::new("git").current_dir(dir.path())
            .args(["worktree", "add", "--detach"]).arg(&wt_path).arg(&head)
            .stdout(Stdio::null()).stderr(Stdio::null()).status().expect("worktree add");
        assert!(status.success() && wt_path.join(".git").is_file());
        fs::write(wt_path.join("a.rs"), "pub fn a() -> i32 { 3 }\n").expect("edit wt");
        let cand = inspect_worktree_candidate(&wt_path, &head, &["a.rs".into()]);
        assert!(cand.acceptable_for_preaccept && cand.candidate_commit.is_some());
        assert_eq!(cand.changed_files, vec!["a.rs"]);
    }

    #[test]
    fn acceptability_fails_closed_for_writer_and_receipt_defects() {
        let report = json!({
            "status": "completed", "usageComplete": true,
            "tasks": [{ "taskId": "t1", "role": "writer", "status": "completed",
                "ownedFiles": ["a.rs"],
                "receipt": { "changedFiles": ["a.rs"], "truncated": true, "modelMismatch": true } }]
        });
        let (ok, reasons) = evaluate_phase_acceptability(&report, None);
        assert!(!ok);
        for key in ["truncated_output_or_receipt", "model_mismatch", "missing_candidate_artifact"] {
            assert!(reasons.contains(&key.to_string()), "missing {key}");
        }
        let ev = build_runtime_test_evidence(&report, None, &reasons);
        assert!(!ev.all_passed && ev.has_unverified_items);
    }

    #[test]
    fn acceptability_catches_needs_evidence_and_incomplete_usage() {
        let report = json!({
            "status": "completed", "usageComplete": false,
            "tasks": [{ "taskId": "t1", "role": "readonly", "status": "needs_evidence" }]
        });
        let (ok, reasons) = evaluate_phase_acceptability(&report, None);
        assert!(!ok);
        assert!(reasons.contains(&"usage_incomplete".to_string()));
        assert!(reasons.contains(&"task_needs_evidence".to_string()));
    }
}
