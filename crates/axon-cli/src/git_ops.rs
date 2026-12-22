//! Real Git worktree, atomic CAS baseline-drift protection, conflict preservation,
//! and non-destructive targeted post-merge rollback helpers.

use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

const WORKTREE_OWNER_STAMP: &str = "axon-worktree-owner.json";

#[derive(Debug, Error)]
pub enum GitOpError {
    #[error("git command failed (`git {args}`): {stderr}")]
    GitFailed { args: String, stderr: String },

    #[error(
        "rollback refused: {reason} (conflicting_files={conflicting_files:?}, patch={patch_path:?}, diagnostic={diagnostic_path:?})"
    )]
    RollbackRefused {
        reason: String,
        conflicting_files: Vec<String>,
        patch_path: Option<String>,
        diagnostic_path: Option<String>,
    },

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Summary returned after a successful non-destructive targeted rollback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollbackReport {
    pub baseline_commit: String,
    pub rolled_back_commit: String,
    pub reverted_files: Vec<String>,
    pub patch_path: Option<String>,
    pub diagnostic_path: Option<String>,
}

/// Outcome of attempting to merge a candidate branch into the checked-out commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeOutcome {
    Applied {
        merged_commit: String,
    },
    Drifted {
        expected_baseline: String,
        observed_head: String,
        patch_path: String,
        diagnostic: String,
    },
    Conflict {
        patch_path: String,
        diagnostic: String,
    },
}

struct RepoMergeLock {
    path: PathBuf,
}

impl RepoMergeLock {
    fn acquire(repo_dir: &Path) -> Result<Self, GitOpError> {
        let lock_path = git_dir_path(repo_dir)?.join("axon-merge.lock");
        if let Some(parent) = lock_path.parent() {
            fs::create_dir_all(parent)?;
        }
        for _ in 0..100 {
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&lock_path)
            {
                Ok(_) => return Ok(Self { path: lock_path }),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(e) => return Err(GitOpError::Io(e)),
            }
        }
        Err(GitOpError::GitFailed {
            args: "axon-merge.lock".into(),
            stderr: format!("timed out acquiring merge lock {}", lock_path.display()),
        })
    }
}

impl Drop for RepoMergeLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Execute `git` inside `repo_dir` and return trimmed stdout.
pub fn git(repo_dir: &Path, args: &[&str]) -> Result<String, GitOpError> {
    let out = Command::new("git")
        .args(args)
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(GitOpError::GitFailed {
            args: args.join(" "),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn git_bytes(repo_dir: &Path, args: &[&str]) -> Result<Vec<u8>, GitOpError> {
    let out = Command::new("git")
        .args(args)
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(GitOpError::GitFailed {
            args: args.join(" "),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    Ok(out.stdout)
}

fn git_dir_path(repo_dir: &Path) -> Result<PathBuf, GitOpError> {
    let raw = git(repo_dir, &["rev-parse", "--git-dir"])?;
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        Ok(p)
    } else {
        Ok(repo_dir.join(p))
    }
}

fn norm_ci(path: &str) -> String {
    path.replace('\\', "/")
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase()
}

/// Captured identity of `HEAD` (symbolic branch ref or detached commit) plus its resolved SHA.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HeadIdentity {
    Symbolic { ref_name: String, commit: String },
    Detached { commit: String },
}

impl HeadIdentity {
    pub fn commit(&self) -> &str {
        match self {
            Self::Symbolic { commit, .. } | Self::Detached { commit } => commit,
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Symbolic { ref_name, commit } => format!("{ref_name}@{commit}"),
            Self::Detached { commit } => format!("DETACHED@{commit}"),
        }
    }

    /// Return true when both identities target the same symbolic branch ref or are both detached.
    pub fn matches_target_ref(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Symbolic { ref_name: a, .. }, Self::Symbolic { ref_name: b, .. }) => a == b,
            (Self::Detached { .. }, Self::Detached { .. }) => true,
            _ => false,
        }
    }

    /// Return a clone with the commit SHA replaced while preserving branch/detached kind.
    pub fn with_commit(&self, commit: String) -> Self {
        match self {
            Self::Symbolic { ref_name, .. } => Self::Symbolic {
                ref_name: ref_name.clone(),
                commit,
            },
            Self::Detached { .. } => Self::Detached { commit },
        }
    }
}

/// Complete identity of a repository worktree and its checked-out ref/commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceIdentity {
    pub repo_common_dir: PathBuf,
    pub worktree_root: PathBuf,
    pub git_dir: PathBuf,
    pub head: HeadIdentity,
}

impl WorkspaceIdentity {
    /// Return true when repository location, worktree root, git dir, and branch/detached target match.
    pub fn matches_location_and_ref(&self, other: &Self) -> bool {
        self.repo_common_dir == other.repo_common_dir
            && self.worktree_root == other.worktree_root
            && self.git_dir == other.git_dir
            && self.head.matches_target_ref(&other.head)
    }

    /// Return a clone with the commit SHA updated while preserving location and ref identity.
    pub fn with_commit(&self, commit: String) -> Self {
        Self {
            repo_common_dir: self.repo_common_dir.clone(),
            worktree_root: self.worktree_root.clone(),
            git_dir: self.git_dir.clone(),
            head: self.head.with_commit(commit),
        }
    }

    pub fn describe(&self) -> String {
        format!(
            "worktree={} common={} head={}",
            self.worktree_root.display(),
            self.repo_common_dir.display(),
            self.head.describe()
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeReceipt {
    pub repo_common_dir: PathBuf,
    pub worktree_root: PathBuf,
    pub git_dir: PathBuf,
    pub baseline_commit: String,
    pub merged_commit: String,
    pub target_head: HeadIdentity,
}

/// Durable ownership metadata tying a task attempt to the exact Git worktree instance it created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeInstanceRecord {
    pub instance_id: String,
    pub run_id: String,
    pub task_id: String,
    pub attempt_id: String,
    pub repo_common_dir: PathBuf,
    pub worktree_root: PathBuf,
    pub worktree_git_dir: PathBuf,
    pub branch_ref: String,
    pub baseline_commit: String,
    pub owner_pid: u32,
    pub created_at_ms: u64,
}

/// Outcome of an ownership-verified worktree cleanup attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeCleanupStatus {
    Cleaned,
    AlreadyCleaned,
    AlreadyAbsent,
    Preserved,
}

/// Persistent audit record describing the result of inspecting/cleaning one worktree instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeCleanupRecord {
    pub status: WorktreeCleanupStatus,
    pub instance_id: String,
    pub path: String,
    pub branch_ref: String,
    pub cleaned_at_ms: u64,
    pub reason: String,
    #[serde(default)]
    pub dirty_paths: Vec<String>,
}

/// Parsed stanza from `git worktree list --porcelain`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreePorcelainEntry {
    pub path: PathBuf,
    pub head: Option<String>,
    pub branch_ref: Option<String>,
    pub detached: bool,
    pub locked: bool,
    pub prunable: bool,
}

/// RAII guard that removes and prunes an isolated secondary Git worktree on drop unless disarmed.
#[derive(Debug)]
pub struct WorktreeGuard<'a> {
    repo_dir: &'a Path,
    wt_dir: PathBuf,
    owned: Option<WorktreeInstanceRecord>,
    armed: bool,
}

impl<'a> WorktreeGuard<'a> {
    pub fn new(repo_dir: &'a Path, wt_dir: PathBuf) -> Self {
        Self {
            repo_dir,
            wt_dir,
            owned: None,
            armed: true,
        }
    }

    pub fn new_owned(repo_dir: &'a Path, record: WorktreeInstanceRecord) -> Self {
        let wt_dir = record.worktree_root.clone();
        Self {
            repo_dir,
            wt_dir,
            owned: Some(record),
            armed: true,
        }
    }

    pub fn path(&self) -> &Path {
        &self.wt_dir
    }

    pub fn record(&self) -> Option<&WorktreeInstanceRecord> {
        self.owned.as_ref()
    }

    pub fn cleanup(mut self) -> Option<WorktreeCleanupRecord> {
        self.remove_now()
    }

    fn remove_now(&mut self) -> Option<WorktreeCleanupRecord> {
        if !self.armed {
            return None;
        }
        self.armed = false;
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        if let Some(ref record) = self.owned {
            Some(safe_remove_owned_worktree(
                self.repo_dir,
                record,
                true,
                now_ms,
            ))
        } else {
            remove_worktree(self.repo_dir, &self.wt_dir);
            prune_worktrees(self.repo_dir);
            None
        }
    }
}

impl Drop for WorktreeGuard<'_> {
    fn drop(&mut self) {
        let _ = self.remove_now();
    }
}

/// Normalize a filesystem path for cross-platform identity comparisons (strips Windows `\\?\`).
pub fn normalize_fs_path(path: &Path) -> String {
    let resolved = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut s = resolved.to_string_lossy().replace('\\', "/");
    if let Some(rest) = s.strip_prefix("//?/UNC/") {
        s = format!("//{rest}");
    } else if let Some(rest) = s.strip_prefix("//?/unc/") {
        s = format!("//{rest}");
    } else if let Some(rest) = s.strip_prefix("//?/") {
        s = rest.to_string();
    }
    let trimmed = s.trim_end_matches('/');
    if cfg!(windows) {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

fn clean_display_path(path: PathBuf) -> PathBuf {
    let s = path.to_string_lossy();
    if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{rest}"))
    } else if let Some(rest) = s.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        path
    }
}

fn canonicalize_git_path(repo_dir: &Path, raw: &str) -> Result<PathBuf, GitOpError> {
    let p = PathBuf::from(raw);
    let abs = if p.is_absolute() { p } else { repo_dir.join(p) };
    Ok(clean_display_path(fs::canonicalize(abs)?))
}

/// Capture canonical repository, worktree, git-dir, branch/detached, and commit identity.
pub fn capture_workspace_identity(repo_dir: &Path) -> Result<WorkspaceIdentity, GitOpError> {
    let common_raw = git(repo_dir, &["rev-parse", "--git-common-dir"])?;
    let toplevel_raw = git(repo_dir, &["rev-parse", "--show-toplevel"])?;
    let git_dir_raw = git(repo_dir, &["rev-parse", "--git-dir"])?;
    let head = read_head_identity(repo_dir)?;
    Ok(WorkspaceIdentity {
        repo_common_dir: canonicalize_git_path(repo_dir, &common_raw)?,
        worktree_root: canonicalize_git_path(repo_dir, &toplevel_raw)?,
        git_dir: canonicalize_git_path(repo_dir, &git_dir_raw)?,
        head,
    })
}

/// Compute a commit-advance-invariant fingerprint tying an idempotency key to one repository.
pub fn compute_repo_fingerprint(
    repo_dir: &Path,
    ws: &WorkspaceIdentity,
) -> Result<String, GitOpError> {
    let roots_raw = git(repo_dir, &["rev-list", "--max-parents=0", "HEAD"])?;
    let mut roots: Vec<&str> = roots_raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    roots.sort_unstable();
    let payload = format!(
        "{}\0{}\0{}\0{}",
        ws.repo_common_dir.display(),
        ws.worktree_root.display(),
        ws.git_dir.display(),
        roots.join(",")
    );
    Ok(axon_core::sha256_hex(payload.as_bytes()))
}

pub fn merge_receipt_path(git_dir: &Path, merged_commit: &str) -> PathBuf {
    git_dir
        .join("axon-recovery")
        .join("merge-receipts")
        .join(format!("{merged_commit}.json"))
}

fn write_merge_receipt(receipt: &MergeReceipt) -> Result<(), GitOpError> {
    let path = merge_receipt_path(&receipt.git_dir, &receipt.merged_commit);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(receipt).map_err(|e| GitOpError::GitFailed {
        args: "write merge receipt".into(),
        stderr: e.to_string(),
    })?;
    fs::write(&path, json)?;
    Ok(())
}

pub fn load_merge_receipt(
    git_dir: &Path,
    merged_commit: &str,
) -> Result<Option<MergeReceipt>, String> {
    let path = merge_receipt_path(git_dir, merged_commit);
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(&path)
        .map_err(|e| format!("failed to read merge receipt {}: {e}", path.display()))?;
    let receipt: MergeReceipt = serde_json::from_str(&raw)
        .map_err(|e| format!("corrupt merge receipt {}: {e}", path.display()))?;
    Ok(Some(receipt))
}

fn read_head_identity(repo_dir: &Path) -> Result<HeadIdentity, GitOpError> {
    let commit = head_commit(repo_dir)?;
    let sym_out = Command::new("git")
        .args(["symbolic-ref", "-q", "HEAD"])
        .current_dir(repo_dir)
        .output()?;
    if sym_out.status.success() {
        let ref_name = String::from_utf8_lossy(&sym_out.stdout).trim().to_string();
        if !ref_name.is_empty() {
            return Ok(HeadIdentity::Symbolic { ref_name, commit });
        }
    }
    Ok(HeadIdentity::Detached { commit })
}

fn parse_porcelain_z_paths(raw: &[u8]) -> Vec<String> {
    let tokens: Vec<&[u8]> = raw.split(|&b| b == 0).collect();
    let mut paths = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        let tok = tokens[i];
        i += 1;
        if tok.is_empty() {
            continue;
        }
        if tok.len() >= 4 {
            let x = tok[0];
            let y = tok[1];
            let path = String::from_utf8_lossy(&tok[3..]).replace('\\', "/");
            if !path.is_empty() {
                paths.push(path);
            }
            if (x == b'R' || x == b'C' || y == b'R' || y == b'C') && i < tokens.len() {
                let orig = String::from_utf8_lossy(tokens[i]).replace('\\', "/");
                if !orig.is_empty() {
                    paths.push(orig);
                }
                i += 1;
            }
        }
    }
    paths
}

fn list_dirty_and_ignored_paths(repo_dir: &Path) -> Result<Vec<String>, GitOpError> {
    let raw = git_bytes(
        repo_dir,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "-uall",
            "--ignored=matching",
        ],
    )?;
    Ok(parse_porcelain_z_paths(&raw))
}

fn parse_single_tree_entry(raw: &[u8]) -> Option<(String, String)> {
    let text = String::from_utf8_lossy(raw);
    let entry = text.split('\0').find(|s| !s.is_empty())?;
    let (meta, _) = entry.split_once('\t')?;
    let mut parts = meta.split_whitespace();
    let mode = parts.next()?.to_string();
    let _kind = parts.next()?;
    let oid = parts.next()?.to_string();
    Some((mode, oid))
}

fn parse_single_index_entry(raw: &[u8]) -> Result<Option<(String, String)>, GitOpError> {
    let entries: Vec<&[u8]> = raw.split(|&b| b == 0).filter(|s| !s.is_empty()).collect();
    if entries.is_empty() {
        return Ok(None);
    }
    if entries.len() > 1 {
        return Err(GitOpError::GitFailed {
            args: "ls-files --stage".into(),
            stderr: "multiple index entries (unmerged or ambiguous path)".into(),
        });
    }
    let line = String::from_utf8_lossy(entries[0]);
    let (meta, _) = line.split_once('\t').ok_or_else(|| GitOpError::GitFailed {
        args: "ls-files --stage".into(),
        stderr: format!("malformed stage entry: {line}"),
    })?;
    let mut parts = meta.split_whitespace();
    let mode = parts.next().unwrap_or("").to_string();
    let oid = parts.next().unwrap_or("").to_string();
    let stage = parts.next().unwrap_or("");
    if stage != "0" {
        return Ok(None);
    }
    Ok(Some((mode, oid)))
}

fn has_non_dir_ancestor(repo_dir: &Path, rel: &str) -> bool {
    let mut cur = repo_dir.to_path_buf();
    let comps: Vec<Component<'_>> = Path::new(rel).components().collect();
    if comps.len() <= 1 {
        return false;
    }
    for comp in &comps[..comps.len() - 1] {
        cur.push(comp);
        match fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_dir() => return true,
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => return false,
            Err(_) => return true,
        }
    }
    false
}

/// Verify directly against the index, Git tree objects, and live disk bytes (including ignored
/// paths) that every path in `changes` matches `commit_sha` cleanly and has no unowned occupant.
fn verify_target_paths_clean_for_commit(
    repo_dir: &Path,
    commit_sha: &str,
    changes: &[(char, String)],
    is_rollback: bool,
) -> Result<Vec<String>, GitOpError> {
    let dirty = list_dirty_and_ignored_paths(repo_dir)?;
    let mut conflicts = Vec::new();
    for (status, path) in changes {
        let overlap_dirty = dirty.iter().any(|d| paths_overlap(path, d));
        if overlap_dirty {
            conflicts.push(path.clone());
            continue;
        }
        let expected_absent = if is_rollback {
            *status == 'D'
        } else {
            *status == 'A'
        };
        let abs = repo_dir.join(path);
        if expected_absent {
            match fs::symlink_metadata(&abs) {
                Ok(_) => {
                    conflicts.push(path.clone());
                    continue;
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(_) => {
                    conflicts.push(path.clone());
                    continue;
                }
            }
            if has_non_dir_ancestor(repo_dir, path) {
                conflicts.push(path.clone());
                continue;
            }
            let idx_raw = git_bytes(repo_dir, &["ls-files", "--stage", "-z", "--", path])?;
            if !idx_raw.is_empty() {
                conflicts.push(path.clone());
            }
            continue;
        }

        let tree_raw = git_bytes(repo_dir, &["ls-tree", "-z", commit_sha, "--", path])?;
        let Some((tree_mode, tree_oid)) = parse_single_tree_entry(&tree_raw) else {
            conflicts.push(path.clone());
            continue;
        };
        let idx_raw = git_bytes(repo_dir, &["ls-files", "--stage", "-z", "--", path])?;
        let idx_ok = match parse_single_index_entry(&idx_raw) {
            Ok(Some((m, oid))) => m == tree_mode && oid == tree_oid,
            _ => false,
        };
        if !idx_ok {
            conflicts.push(path.clone());
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&abs) else {
            conflicts.push(path.clone());
            continue;
        };
        if tree_mode == "120000" {
            if !meta.file_type().is_symlink() {
                conflicts.push(path.clone());
                continue;
            }
            let target_str = fs::read_link(&abs)
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default();
            let blob = git_bytes(repo_dir, &["cat-file", "blob", &tree_oid]).unwrap_or_default();
            if target_str.as_bytes() != blob.as_slice() {
                conflicts.push(path.clone());
            }
        } else {
            if meta.file_type().is_symlink() || !meta.is_file() {
                conflicts.push(path.clone());
                continue;
            }
            let disk_oid = git(repo_dir, &["hash-object", "--", path]).unwrap_or_default();
            if disk_oid != tree_oid {
                conflicts.push(path.clone());
            }
        }
    }
    Ok(conflicts)
}

fn paths_overlap(a: &str, b: &str) -> bool {
    let ac = norm_ci(a);
    let bc = norm_ci(b);
    ac == bc || ac.starts_with(&format!("{bc}/")) || bc.starts_with(&format!("{ac}/"))
}

fn has_in_progress_git_op(repo_dir: &Path) -> Result<Option<&'static str>, GitOpError> {
    let git_dir = git_dir_path(repo_dir)?;
    for (marker, label) in [
        ("MERGE_HEAD", "merge"),
        ("REBASE_HEAD", "rebase"),
        ("CHERRY_PICK_HEAD", "cherry-pick"),
        ("REVERT_HEAD", "revert"),
    ] {
        if git_dir.join(marker).exists() {
            return Ok(Some(label));
        }
    }
    let unmerged = git_bytes(repo_dir, &["ls-files", "-u", "-z"])?;
    if !unmerged.is_empty() {
        return Ok(Some("unmerged-index"));
    }
    Ok(None)
}

fn list_dirty_paths(repo_dir: &Path) -> Result<Vec<String>, GitOpError> {
    list_dirty_and_ignored_paths(repo_dir)
}

fn list_commit_changes(
    repo_dir: &Path,
    from_sha: &str,
    to_sha: &str,
) -> Result<Vec<(char, String)>, GitOpError> {
    let raw = git_bytes(
        repo_dir,
        &[
            "diff-tree",
            "-r",
            "--name-status",
            "--no-renames",
            "-z",
            from_sha,
            to_sha,
        ],
    )?;
    let tokens: Vec<&[u8]> = raw.split(|&b| b == 0).filter(|t| !t.is_empty()).collect();
    let mut changes = Vec::new();
    let mut i = 0;
    while i + 1 < tokens.len() {
        let status_str = String::from_utf8_lossy(tokens[i]);
        let path_str = String::from_utf8_lossy(tokens[i + 1]).replace('\\', "/");
        i += 2;
        let status = if status_str.chars().count() == 1 {
            status_str.chars().next().unwrap_or('?')
        } else {
            '?'
        };
        changes.push((status, path_str));
    }
    if i < tokens.len() {
        return Err(GitOpError::GitFailed {
            args: format!("diff-tree {from_sha} {to_sha}"),
            stderr: "malformed NUL-delimited diff-tree output".into(),
        });
    }
    Ok(changes)
}

fn resolve_commit(repo_dir: &Path, rev: &str) -> Result<String, GitOpError> {
    let spec = format!("{rev}^{{commit}}");
    git(repo_dir, &["rev-parse", "--verify", &spec])
}

fn effective_refusal_patch_path(repo_dir: &Path, patch_path: &Path) -> PathBuf {
    let parent = patch_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let inside_worktree = match (
        repo_dir.canonicalize(),
        parent.canonicalize(),
        git_dir_path(repo_dir).and_then(|g| Ok(g.canonicalize()?)),
    ) {
        (Ok(repo_c), Ok(parent_c), Ok(git_c)) => {
            parent_c.starts_with(&repo_c) && !parent_c.starts_with(&git_c)
        }
        (Ok(repo_c), Ok(parent_c), Err(_)) => parent_c.starts_with(&repo_c),
        _ => false,
    };
    if inside_worktree && let Ok(git_dir) = git_dir_path(repo_dir) {
        let name = patch_path
            .file_name()
            .unwrap_or_else(|| std::ffi::OsStr::new("refused.patch"));
        return git_dir.join("axon-recovery").join(name);
    }
    patch_path.to_path_buf()
}

fn write_merge_diagnostic(
    repo_dir: &Path,
    patch_path: &Path,
    label: &str,
    content: &str,
) -> Option<PathBuf> {
    let inside_repo = match (
        repo_dir.canonicalize(),
        patch_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .canonicalize(),
    ) {
        (Ok(repo_c), Ok(patch_parent_c)) => patch_parent_c.starts_with(&repo_c),
        _ => false,
    };

    let diag_path = if inside_repo {
        let git_dir = git_dir_path(repo_dir).ok()?;
        let dir = git_dir.join("axon-recovery");
        let name = patch_path
            .file_name()
            .map(|n| format!("{}.{label}.diag.txt", n.to_string_lossy()))
            .unwrap_or_else(|| format!("merge.{label}.diag.txt"));
        dir.join(name)
    } else {
        PathBuf::from(format!("{}.diag.txt", patch_path.display()))
    };

    if let Some(parent) = diag_path.parent() {
        fs::create_dir_all(parent).ok()?;
    }
    fs::write(&diag_path, content).ok()?;
    Some(diag_path)
}

fn remove_empty_parents(repo_dir: &Path, rel: &str) {
    let mut parent = Path::new(rel).parent();
    while let Some(rel_parent) = parent {
        if rel_parent.as_os_str().is_empty()
            || rel_parent
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
        {
            break;
        }
        let abs = repo_dir.join(rel_parent);
        if fs::remove_dir(&abs).is_err() {
            break;
        }
        parent = rel_parent.parent();
    }
}

/// Initialize an isolated Git repository on branch `main` with local-only commit identity.
pub fn init_temp_git_repo(repo_dir: &Path) -> Result<(), GitOpError> {
    git(repo_dir, &["init", "-b", "main"])?;
    git(repo_dir, &["config", "user.name", "AXON Local Test"])?;
    git(
        repo_dir,
        &["config", "user.email", "axon-local@example.invalid"],
    )?;
    git(repo_dir, &["config", "core.autocrlf", "false"])?;
    Ok(())
}

/// Stage all files and commit with `msg`, returning the full commit SHA.
pub fn commit_all(repo_dir: &Path, msg: &str) -> Result<String, GitOpError> {
    git(repo_dir, &["add", "-A"])?;
    git(repo_dir, &["commit", "-m", msg])?;
    head_commit(repo_dir)
}

/// Read the current `HEAD` commit SHA.
pub fn head_commit(repo_dir: &Path) -> Result<String, GitOpError> {
    git(repo_dir, &["rev-parse", "HEAD"])
}

/// Return true if tracked or untracked files differ from `HEAD`.
pub fn is_dirty_tracked(repo_dir: &Path) -> Result<bool, GitOpError> {
    let out = git(repo_dir, &["status", "--porcelain"])?;
    Ok(!out.is_empty())
}

/// Create an isolated Git worktree on a new branch rooted at `base_commit`.
pub fn create_worktree(
    repo_dir: &Path,
    wt_dir: &Path,
    branch: &str,
    base_commit: &str,
) -> Result<(), GitOpError> {
    let wt = wt_dir.to_string_lossy();
    git(
        repo_dir,
        &["worktree", "add", "-b", branch, wt.as_ref(), base_commit],
    )?;
    Ok(())
}

/// Create an isolated Git worktree and stamp its private Git admin directory with an ownership
/// record so future cleanup/recovery can prove exact instance ownership without polluting `git status`.
#[allow(clippy::too_many_arguments)]
pub fn create_owned_worktree(
    repo_dir: &Path,
    wt_dir: &Path,
    branch: &str,
    base_commit: &str,
    run_id: &str,
    task_id: &str,
    attempt_id: &str,
    created_at_ms: u64,
) -> Result<WorktreeInstanceRecord, GitOpError> {
    create_worktree(repo_dir, wt_dir, branch, base_commit)?;
    let ws = capture_workspace_identity(wt_dir)?;
    let branch_ref = if branch.starts_with("refs/heads/") {
        branch.to_string()
    } else {
        format!("refs/heads/{branch}")
    };
    let record = WorktreeInstanceRecord {
        instance_id: format!("wt_{}", Uuid::new_v4().simple()),
        run_id: run_id.to_string(),
        task_id: task_id.to_string(),
        attempt_id: attempt_id.to_string(),
        repo_common_dir: ws.repo_common_dir,
        worktree_root: ws.worktree_root,
        worktree_git_dir: ws.git_dir.clone(),
        branch_ref,
        baseline_commit: base_commit.to_string(),
        owner_pid: std::process::id(),
        created_at_ms,
    };
    let stamp_path = ws.git_dir.join(WORKTREE_OWNER_STAMP);
    let json = serde_json::to_string_pretty(&record).map_err(|e| GitOpError::GitFailed {
        args: "serialize worktree owner stamp".into(),
        stderr: e.to_string(),
    })?;
    fs::write(&stamp_path, json)?;
    Ok(record)
}

/// Parse `git worktree list --porcelain` into full per-worktree stanzas.
pub fn parse_worktree_porcelain(raw: &str) -> Vec<WorktreePorcelainEntry> {
    let mut entries = Vec::new();
    let mut current: Option<WorktreePorcelainEntry> = None;
    for line in raw.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            if let Some(e) = current.take() {
                entries.push(e);
            }
            continue;
        }
        if let Some(path) = line.strip_prefix("worktree ") {
            if let Some(e) = current.take() {
                entries.push(e);
            }
            current = Some(WorktreePorcelainEntry {
                path: PathBuf::from(path.trim()),
                head: None,
                branch_ref: None,
                detached: false,
                locked: false,
                prunable: false,
            });
        } else if let Some(entry) = current.as_mut() {
            if let Some(head) = line.strip_prefix("HEAD ") {
                entry.head = Some(head.trim().to_string());
            } else if let Some(br) = line.strip_prefix("branch ") {
                entry.branch_ref = Some(br.trim().to_string());
            } else if line == "detached" {
                entry.detached = true;
            } else if line == "locked" || line.starts_with("locked ") {
                entry.locked = true;
            } else if line == "prunable" || line.starts_with("prunable ") {
                entry.prunable = true;
            }
        }
    }
    if let Some(e) = current.take() {
        entries.push(e);
    }
    entries
}

/// Return true if OS process `pid` appears to be running.
#[cfg(windows)]
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let Ok(out) = Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
        .output()
    else {
        return false;
    };
    let needle = format!("\"{pid}\"");
    String::from_utf8_lossy(&out.stdout).contains(&needle)
}

#[cfg(unix)]
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn worktree_cleanup_audit_path(repo_common_dir: &Path, instance_id: &str) -> PathBuf {
    repo_common_dir
        .join("axon-recovery")
        .join("worktree-cleanups")
        .join(format!("{instance_id}.json"))
}

/// Load a durable cleanup audit record for `instance_id`, if previously persisted.
pub fn load_persisted_worktree_cleanup(
    repo_common_dir: &Path,
    instance_id: &str,
) -> Option<WorktreeCleanupRecord> {
    let path = worktree_cleanup_audit_path(repo_common_dir, instance_id);
    let raw = fs::read_to_string(path).ok()?;
    serde_json::from_str(&raw).ok()
}

fn persist_worktree_cleanup(repo_common_dir: &Path, rec: &WorktreeCleanupRecord) {
    let path = worktree_cleanup_audit_path(repo_common_dir, &rec.instance_id);
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(rec) {
        let _ = fs::write(path, json);
    }
}

/// Verify exact instance ownership, branch, lock state, live owner occupancy, and cleanliness
/// before removing a secondary Git worktree. Never removes the main worktree or an unverified
/// directory occupying a reused path.
pub fn safe_remove_owned_worktree(
    repo_dir: &Path,
    record: &WorktreeInstanceRecord,
    allow_current_process_dirty: bool,
    now_ms: u64,
) -> WorktreeCleanupRecord {
    let make = |status, reason: String, dirty_paths: Vec<String>| WorktreeCleanupRecord {
        status,
        instance_id: record.instance_id.clone(),
        path: record.worktree_root.display().to_string(),
        branch_ref: record.branch_ref.clone(),
        cleaned_at_ms: now_ms,
        reason,
        dirty_paths,
    };

    if let Some(prev) =
        load_persisted_worktree_cleanup(&record.repo_common_dir, &record.instance_id)
        && matches!(
            prev.status,
            WorktreeCleanupStatus::Cleaned
                | WorktreeCleanupStatus::AlreadyCleaned
                | WorktreeCleanupStatus::AlreadyAbsent
        )
    {
        if record.worktree_root.exists() {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!(
                    "worktree instance {} was already cleaned at {}; current directory at path is not owned by this task",
                    record.instance_id, prev.cleaned_at_ms
                ),
                Vec::new(),
            );
        }
        return make(
            WorktreeCleanupStatus::AlreadyCleaned,
            format!(
                "worktree instance {} was already cleaned at {}",
                record.instance_id, prev.cleaned_at_ms
            ),
            Vec::new(),
        );
    }

    let wt_path = &record.worktree_root;
    let wt_norm = normalize_fs_path(wt_path);
    let repo_norm = normalize_fs_path(repo_dir);
    if wt_norm == repo_norm {
        return make(
            WorktreeCleanupStatus::Preserved,
            "refusing to remove main repository worktree".into(),
            Vec::new(),
        );
    }

    let list_out = match Command::new("git")
        .args(["--no-optional-locks", "worktree", "list", "--porcelain"])
        .current_dir(repo_dir)
        .output()
    {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout).to_string(),
        Ok(out) => {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!(
                    "failed to list git worktrees: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                ),
                Vec::new(),
            );
        }
        Err(e) => {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!("failed to invoke git worktree list: {e}"),
                Vec::new(),
            );
        }
    };

    let entries = parse_worktree_porcelain(&list_out);
    let matched = entries
        .iter()
        .enumerate()
        .find(|(idx, e)| *idx > 0 && normalize_fs_path(&e.path) == wt_norm)
        .map(|(_, e)| e);

    let Some(entry) = matched else {
        if !wt_path.exists() {
            prune_worktrees(repo_dir);
            let rec = make(
                WorktreeCleanupStatus::AlreadyAbsent,
                "owned worktree path is no longer registered or present".into(),
                Vec::new(),
            );
            persist_worktree_cleanup(&record.repo_common_dir, &rec);
            return rec;
        }
        return make(
            WorktreeCleanupStatus::Preserved,
            "path exists on disk but is not a registered secondary worktree".into(),
            Vec::new(),
        );
    };

    if entry.locked || record.worktree_git_dir.join("locked").exists() {
        return make(
            WorktreeCleanupStatus::Preserved,
            "worktree is locked; refusing removal".into(),
            Vec::new(),
        );
    }
    if entry.detached || entry.branch_ref.as_deref() != Some(record.branch_ref.as_str()) {
        return make(
            WorktreeCleanupStatus::Preserved,
            format!(
                "worktree branch mismatch: expected `{}`, observed `{:?}` (detached={})",
                record.branch_ref, entry.branch_ref, entry.detached
            ),
            Vec::new(),
        );
    }

    let live_ws = match capture_workspace_identity(wt_path) {
        Ok(ws) => ws,
        Err(e) => {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!("failed to inspect live worktree identity: {e}"),
                Vec::new(),
            );
        }
    };
    if normalize_fs_path(&live_ws.repo_common_dir) != normalize_fs_path(&record.repo_common_dir)
        || normalize_fs_path(&live_ws.worktree_root) != wt_norm
        || normalize_fs_path(&live_ws.git_dir) != normalize_fs_path(&record.worktree_git_dir)
    {
        return make(
            WorktreeCleanupStatus::Preserved,
            format!(
                "worktree admin git-dir or repo identity mismatch: expected={}, observed={}",
                record.worktree_git_dir.display(),
                live_ws.git_dir.display()
            ),
            Vec::new(),
        );
    }

    let stamp_path = live_ws.git_dir.join(WORKTREE_OWNER_STAMP);
    let stamp_raw = match fs::read_to_string(&stamp_path) {
        Ok(s) => s,
        Err(e) => {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!(
                    "worktree ownership stamp missing or unreadable ({}): {e}",
                    stamp_path.display()
                ),
                Vec::new(),
            );
        }
    };
    let stamp: WorktreeInstanceRecord = match serde_json::from_str(&stamp_raw) {
        Ok(r) => r,
        Err(e) => {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!("corrupt worktree ownership stamp: {e}"),
                Vec::new(),
            );
        }
    };
    let stamp_matches = stamp.instance_id == record.instance_id
        && stamp.run_id == record.run_id
        && stamp.task_id == record.task_id
        && stamp.attempt_id == record.attempt_id
        && stamp.branch_ref == record.branch_ref
        && normalize_fs_path(&stamp.worktree_root) == wt_norm
        && normalize_fs_path(&stamp.repo_common_dir) == normalize_fs_path(&record.repo_common_dir);
    if !stamp_matches {
        return make(
            WorktreeCleanupStatus::Preserved,
            format!(
                "worktree ownership stamp mismatch: expected instance `{}`, found `{}`",
                record.instance_id, stamp.instance_id
            ),
            Vec::new(),
        );
    }

    let is_self_owner = allow_current_process_dirty && record.owner_pid == std::process::id();
    if !is_self_owner && record.owner_pid != std::process::id() && is_pid_alive(record.owner_pid) {
        return make(
            WorktreeCleanupStatus::Preserved,
            format!(
                "worktree owner process {} is still alive; refusing external removal",
                record.owner_pid
            ),
            Vec::new(),
        );
    }

    let dirty_paths = match list_dirty_and_ignored_paths(wt_path) {
        Ok(paths) => paths,
        Err(e) => {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!("failed to verify worktree cleanliness: {e}"),
                Vec::new(),
            );
        }
    };
    if !dirty_paths.is_empty() && !is_self_owner {
        return make(
            WorktreeCleanupStatus::Preserved,
            "worktree contains uncommitted, untracked, or ignored changes; refusing removal".into(),
            dirty_paths,
        );
    }

    let use_force = is_self_owner && !dirty_paths.is_empty();
    let wt_str = wt_path.to_string_lossy();
    let mut args = vec!["worktree", "remove"];
    if use_force {
        args.push("--force");
    }
    args.push(wt_str.as_ref());
    let rm_out = match Command::new("git")
        .args(&args)
        .current_dir(repo_dir)
        .output()
    {
        Ok(o) => o,
        Err(e) => {
            return make(
                WorktreeCleanupStatus::Preserved,
                format!("failed to invoke git worktree remove: {e}"),
                Vec::new(),
            );
        }
    };
    if !rm_out.status.success() {
        return make(
            WorktreeCleanupStatus::Preserved,
            format!(
                "git worktree remove refused: {}",
                String::from_utf8_lossy(&rm_out.stderr).trim()
            ),
            Vec::new(),
        );
    }
    if wt_path.exists() {
        return make(
            WorktreeCleanupStatus::Preserved,
            "worktree directory still exists after git worktree remove".into(),
            Vec::new(),
        );
    }
    prune_worktrees(repo_dir);
    let rec = make(
        WorktreeCleanupStatus::Cleaned,
        if use_force {
            "owner process cleaned verified self-owned worktree".into()
        } else {
            "removed verified clean owned worktree without --force".into()
        },
        Vec::new(),
    );
    persist_worktree_cleanup(&record.repo_common_dir, &rec);
    rec
}

/// Save a candidate branch's diff against its baseline (using merge-base when diverged) to `patch_path`.
pub fn preserve_patch(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
) -> Result<PathBuf, GitOpError> {
    if let Some(parent) = patch_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let diff_base = match Command::new("git")
        .args(["merge-base", base_commit, branch])
        .current_dir(repo_dir)
        .output()
    {
        Ok(out) if out.status.success() => {
            let mb = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if mb.is_empty() {
                base_commit.to_string()
            } else {
                mb
            }
        }
        _ => base_commit.to_string(),
    };
    let range = format!("{diff_base}..{branch}");
    let out = Command::new("git")
        .args(["diff", "--binary", &range])
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(GitOpError::GitFailed {
            args: format!("diff --binary {range}"),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    fs::write(patch_path, &out.stdout)?;
    Ok(patch_path.to_path_buf())
}

/// Attempt an atomic CAS merge of `branch` onto `base_commit` without mutating `HEAD`, index,
/// or unrelated user files when the baseline has drifted or conflicts occur.
pub fn merge_branch_safely(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
) -> Result<MergeOutcome, GitOpError> {
    merge_branch_safely_with_hook(repo_dir, base_commit, branch, patch_path, commit_msg, None)
}

/// Same as [`merge_branch_safely`], with an optional hook invoked immediately before the atomic
/// `git update-ref` compare-and-swap (used by deterministic TOCTOU concurrency tests).
pub fn merge_branch_safely_with_hook(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
    pre_cas_hook: Option<&dyn Fn(&Path)>,
) -> Result<MergeOutcome, GitOpError> {
    merge_branch_safely_inner(
        repo_dir,
        base_commit,
        None,
        branch,
        patch_path,
        commit_msg,
        pre_cas_hook,
    )
}

/// Attempt an atomic CAS merge requiring exact match against a previously captured
/// [`WorkspaceIdentity`] (repo, worktree, git-dir, branch/detached state, and baseline commit).
pub fn merge_branch_safely_with_identity(
    repo_dir: &Path,
    expected: &WorkspaceIdentity,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
    pre_cas_hook: Option<&dyn Fn(&Path)>,
) -> Result<MergeOutcome, GitOpError> {
    merge_branch_safely_inner(
        repo_dir,
        expected.head.commit(),
        Some(expected),
        branch,
        patch_path,
        commit_msg,
        pre_cas_hook,
    )
}

fn merge_branch_safely_inner(
    repo_dir: &Path,
    base_commit: &str,
    expected_identity: Option<&WorkspaceIdentity>,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
    pre_cas_hook: Option<&dyn Fn(&Path)>,
) -> Result<MergeOutcome, GitOpError> {
    let _lock = RepoMergeLock::acquire(repo_dir)?;
    let expected_sha = resolve_commit(repo_dir, base_commit)?;
    let branch_sha = resolve_commit(repo_dir, branch)?;

    let save_refusal_patch = |b: &str, br: &str| -> Result<PathBuf, GitOpError> {
        let dest = effective_refusal_patch_path(repo_dir, patch_path);
        preserve_patch(repo_dir, b, br, &dest)
    };

    let initial_ws = capture_workspace_identity(repo_dir)?;
    let initial_head = initial_ws.head.clone();
    if let Some(expected_ws) = expected_identity
        && (initial_ws.repo_common_dir != expected_ws.repo_common_dir
            || initial_ws.worktree_root != expected_ws.worktree_root
            || initial_ws.git_dir != expected_ws.git_dir
            || initial_ws.head != expected_ws.head)
    {
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!(
            "workspace/branch identity changed before merge: expected=({}), observed=({}), branch={branch}",
            expected_ws.describe(),
            initial_ws.describe()
        );
        let _ = write_merge_diagnostic(repo_dir, &saved, "drifted", &diagnostic);
        return Ok(MergeOutcome::Drifted {
            expected_baseline: expected_sha,
            observed_head: initial_head.commit().to_string(),
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }
    if initial_head.commit() != expected_sha {
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!(
            "baseline drift detected before merge: expected_baseline={expected_sha}, observed_head={}, branch={branch}",
            initial_head.describe()
        );
        let _ = write_merge_diagnostic(repo_dir, &saved, "drifted", &diagnostic);
        return Ok(MergeOutcome::Drifted {
            expected_baseline: expected_sha,
            observed_head: initial_head.commit().to_string(),
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }

    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!("refusing merge during in-progress git operation: {op}");
        let _ = write_merge_diagnostic(repo_dir, &saved, "conflict", &diagnostic);
        return Ok(MergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }

    // Pure in-memory 3-way merge that never touches HEAD, index, or working tree.
    let merge_tree_out = Command::new("git")
        .args(["merge-tree", "--write-tree", &expected_sha, &branch_sha])
        .current_dir(repo_dir)
        .output()?;
    if !merge_tree_out.status.success() {
        let stdout = String::from_utf8_lossy(&merge_tree_out.stdout)
            .trim()
            .to_string();
        let stderr = String::from_utf8_lossy(&merge_tree_out.stderr)
            .trim()
            .to_string();
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!("merge-tree conflict: {stdout} {stderr}")
            .trim()
            .to_string();
        let _ = write_merge_diagnostic(repo_dir, &saved, "conflict", &diagnostic);
        return Ok(MergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }
    let tree_oid = String::from_utf8_lossy(&merge_tree_out.stdout)
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    if tree_oid.is_empty() {
        return Err(GitOpError::GitFailed {
            args: format!("merge-tree --write-tree {expected_sha} {branch_sha}"),
            stderr: "merge-tree returned empty tree OID".into(),
        });
    }

    let changes = list_commit_changes(repo_dir, &expected_sha, &tree_oid)?;
    let overlapping =
        verify_target_paths_clean_for_commit(repo_dir, &expected_sha, &changes, false)?;
    if !overlapping.is_empty() {
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!(
            "refusing merge because local uncommitted or ignored files overlap candidate paths: {overlapping:?}"
        );
        let _ = write_merge_diagnostic(repo_dir, &saved, "conflict", &diagnostic);
        return Ok(MergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }

    // Create merge commit object in the object DB only (HEAD/index/worktree untouched).
    let merged_commit = git(
        repo_dir,
        &[
            "commit-tree",
            &tree_oid,
            "-p",
            &expected_sha,
            "-p",
            &branch_sha,
            "-m",
            commit_msg,
        ],
    )?;

    if let Some(hook) = pre_cas_hook {
        hook(repo_dir);
    }

    // Re-validate full workspace/HEAD identity (repo + worktree + branch ref + commit),
    // in-progress ops, and live disk/index bytes on every target path immediately before CAS.
    let post_hook_ws = capture_workspace_identity(repo_dir)?;
    if post_hook_ws != initial_ws {
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!(
            "HEAD branch, worktree, or commit changed before merge ref update: initial=({}), observed=({}), branch={branch}",
            initial_ws.describe(),
            post_hook_ws.describe()
        );
        let _ = write_merge_diagnostic(repo_dir, &saved, "drifted", &diagnostic);
        return Ok(MergeOutcome::Drifted {
            expected_baseline: expected_sha,
            observed_head: post_hook_ws.head.commit().to_string(),
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }
    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!("refusing merge during late in-progress git operation: {op}");
        let _ = write_merge_diagnostic(repo_dir, &saved, "conflict", &diagnostic);
        return Ok(MergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }
    let late_overlapping =
        verify_target_paths_clean_for_commit(repo_dir, &expected_sha, &changes, false)?;
    if !late_overlapping.is_empty() {
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!(
            "refusing merge because local files or index changed on candidate paths after preflight: {late_overlapping:?}"
        );
        let _ = write_merge_diagnostic(repo_dir, &saved, "conflict", &diagnostic);
        return Ok(MergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }

    // Atomic compare-and-swap ref update guarded by Git's ref lock on the verified original target.
    let cas_out = match &initial_head {
        HeadIdentity::Symbolic { ref_name, .. } => Command::new("git")
            .args([
                "update-ref",
                "-m",
                commit_msg,
                ref_name,
                &merged_commit,
                &expected_sha,
            ])
            .current_dir(repo_dir)
            .output()?,
        HeadIdentity::Detached { .. } => Command::new("git")
            .args([
                "update-ref",
                "--no-deref",
                "-m",
                commit_msg,
                "HEAD",
                &merged_commit,
                &expected_sha,
            ])
            .current_dir(repo_dir)
            .output()?,
    };

    if !cas_out.status.success() {
        let observed_head = head_commit(repo_dir)?;
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        let saved = save_refusal_patch(&expected_sha, branch)?;
        let diagnostic = format!(
            "atomic CAS baseline drift rejected merge: expected_baseline={expected_sha}, observed_head={observed_head}, stderr={stderr}"
        );
        let _ = write_merge_diagnostic(repo_dir, &saved, "drifted", &diagnostic);
        return Ok(MergeOutcome::Drifted {
            expected_baseline: expected_sha,
            observed_head,
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }

    // Persist applied-merge receipt inside <git-dir>/axon-recovery/merge-receipts so later
    // rollback can verify exact repository, worktree, and branch/detached ownership.
    let receipt = MergeReceipt {
        repo_common_dir: initial_ws.repo_common_dir.clone(),
        worktree_root: initial_ws.worktree_root.clone(),
        git_dir: initial_ws.git_dir.clone(),
        baseline_commit: expected_sha.clone(),
        merged_commit: merged_commit.clone(),
        target_head: initial_head.clone(),
    };
    let _ = write_merge_receipt(&receipt);

    // Materialize ONLY the paths changed by the merge, leaving all unrelated user files untouched.
    for (status, path) in &changes {
        let res = match status {
            'D' => {
                let r = git(repo_dir, &["rm", "-f", "-q", "--", path]);
                if r.is_ok() {
                    remove_empty_parents(repo_dir, path);
                }
                r
            }
            'A' | 'M' | 'T' => git(repo_dir, &["checkout", &merged_commit, "--", path]),
            other => Err(GitOpError::GitFailed {
                args: format!("materialize merge path {path}"),
                stderr: format!("unsupported merge diff status '{other}'"),
            }),
        };
        if let Err(err) = res {
            let diagnostic = format!(
                "merge commit {merged_commit} updated HEAD but materialization failed at {path}: {err}"
            );
            let _ = write_merge_diagnostic(repo_dir, patch_path, "materialize-error", &diagnostic);
            return Err(err);
        }
    }

    Ok(MergeOutcome::Applied { merged_commit })
}

/// Non-destructively roll back a just-applied merge commit back to `expected_baseline`.
///
/// Never runs `git reset --hard` or `git clean`. Preserves all unrelated staged, unstaged,
/// and untracked user files, and refuses (leaving `HEAD` and workspace untouched with saved
/// patch/diagnostic artifacts) if any merged file has overlapping user edits or ancestry is unclear.
pub fn rollback_merge_to_baseline(
    repo_dir: &Path,
    expected_baseline: &str,
    merged_commit: &str,
) -> Result<(), GitOpError> {
    rollback_merge_with_artifacts(repo_dir, expected_baseline, merged_commit, None)?;
    Ok(())
}

/// Non-destructive rollback returning a detailed [`RollbackReport`] and saving recovery
/// patch/diagnostic artifacts under `recovery_dir` (or `<git-dir>/axon-recovery/`).
pub fn rollback_merge_with_artifacts(
    repo_dir: &Path,
    expected_baseline: &str,
    merged_commit: &str,
    recovery_dir: Option<&Path>,
) -> Result<RollbackReport, GitOpError> {
    rollback_merge_inner(
        repo_dir,
        expected_baseline,
        None,
        merged_commit,
        recovery_dir,
    )
}

/// Non-destructive rollback verifying repository, worktree, git-dir, branch/detached identity,
/// and any persisted merge receipt before moving the target ref with atomic CAS.
pub fn rollback_merge_with_identity(
    repo_dir: &Path,
    expected_baseline_identity: &WorkspaceIdentity,
    merged_commit: &str,
    recovery_dir: Option<&Path>,
) -> Result<RollbackReport, GitOpError> {
    rollback_merge_inner(
        repo_dir,
        expected_baseline_identity.head.commit(),
        Some(expected_baseline_identity),
        merged_commit,
        recovery_dir,
    )
}

fn rollback_merge_inner(
    repo_dir: &Path,
    expected_baseline: &str,
    expected_identity: Option<&WorkspaceIdentity>,
    merged_commit: &str,
    recovery_dir: Option<&Path>,
) -> Result<RollbackReport, GitOpError> {
    let _lock = RepoMergeLock::acquire(repo_dir)?;
    let short_merged: String = merged_commit.chars().take(12).collect();
    let default_dir = git_dir_path(repo_dir)?
        .join("axon-recovery")
        .join(format!("rollback-{short_merged}"));
    let rec_dir = recovery_dir.unwrap_or(&default_dir);

    let refuse = |reason: String,
                  conflicting_files: Vec<String>,
                  patch_range: Option<(&str, &str)>| {
        let mut saved_patch: Option<String> = None;
        let mut saved_diag: Option<String> = None;
        if fs::create_dir_all(rec_dir).is_ok() {
            if let Some((b, m)) = patch_range {
                let p = rec_dir.join("merged.patch");
                let range = format!("{b}..{m}");
                if let Ok(out) = Command::new("git")
                    .args(["diff", "--binary", &range])
                    .current_dir(repo_dir)
                    .output()
                    && out.status.success()
                    && fs::write(&p, &out.stdout).is_ok()
                {
                    saved_patch = Some(p.display().to_string());
                }
            }
            let status_txt = git(repo_dir, &["status", "--porcelain=v1"]).unwrap_or_default();
            let current_txt = read_head_identity(repo_dir)
                .map(|h| h.describe())
                .unwrap_or_else(|_| "<unknown>".into());
            let diag = format!(
                "AXON rollback refused\nreason: {reason}\nexpected_baseline: {expected_baseline}\nmerged_commit: {merged_commit}\ncurrent_head: {current_txt}\nconflicting_files: {conflicting_files:?}\npatch_path: {saved_patch:?}\ngit_status:\n{status_txt}\nrecovery: 1) inspect merged.patch; 2) check `git status` and `git branch --show-current`; 3) resolve overlapping edits or switch back to the original branch; 4) re-run `axon recover --rollback-merge <task-id>` or revert manually.\n"
            );
            let d = rec_dir.join("diagnostic.txt");
            if fs::write(&d, diag).is_ok() {
                saved_diag = Some(d.display().to_string());
            }
        }
        GitOpError::RollbackRefused {
            reason,
            conflicting_files,
            patch_path: saved_patch,
            diagnostic_path: saved_diag,
        }
    };

    let baseline_sha = match resolve_commit(repo_dir, expected_baseline) {
        Ok(s) => s,
        Err(e) => {
            return Err(refuse(
                format!("failed to resolve expected baseline `{expected_baseline}`: {e}"),
                vec![],
                None,
            ));
        }
    };
    let merged_sha = match resolve_commit(repo_dir, merged_commit) {
        Ok(s) => s,
        Err(e) => {
            return Err(refuse(
                format!("failed to resolve merged commit `{merged_commit}`: {e}"),
                vec![],
                None,
            ));
        }
    };

    let current_ws = capture_workspace_identity(repo_dir)?;
    let current = current_ws.head.commit().to_string();
    if current != merged_sha {
        return Err(refuse(
            format!("HEAD moved from {merged_sha} to {current}; refusing rollback"),
            vec![],
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    if let Some(expected_ws) = expected_identity
        && !current_ws.matches_location_and_ref(expected_ws)
    {
        return Err(refuse(
            format!(
                "workspace or branch identity changed before rollback: expected=({}), observed=({})",
                expected_ws.describe(),
                current_ws.describe()
            ),
            vec![],
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    let mut receipt_to_remove: Option<PathBuf> = None;
    match load_merge_receipt(&current_ws.git_dir, &merged_sha) {
        Ok(Some(receipt)) => {
            let valid = receipt.merged_commit == merged_sha
                && receipt.baseline_commit == baseline_sha
                && receipt.repo_common_dir == current_ws.repo_common_dir
                && receipt.worktree_root == current_ws.worktree_root
                && receipt.git_dir == current_ws.git_dir
                && receipt.target_head.matches_target_ref(&current_ws.head);
            if !valid {
                return Err(refuse(
                    format!(
                        "merge receipt mismatch before rollback: receipt_target={}, receipt_baseline={}, observed=({})",
                        receipt.target_head.describe(),
                        receipt.baseline_commit,
                        current_ws.describe()
                    ),
                    vec![],
                    Some((&baseline_sha, &merged_sha)),
                ));
            }
            receipt_to_remove = Some(merge_receipt_path(&current_ws.git_dir, &merged_sha));
        }
        Ok(None) => {}
        Err(reason) => {
            return Err(refuse(reason, vec![], Some((&baseline_sha, &merged_sha))));
        }
    }

    if baseline_sha == merged_sha {
        return Err(refuse(
            "expected_baseline equals merged_commit; ambiguous rollback target".into(),
            vec![],
            None,
        ));
    }

    let first_parent = git(
        repo_dir,
        &["rev-parse", "--verify", &format!("{merged_sha}^1")],
    )
    .ok();
    if first_parent.as_deref() != Some(baseline_sha.as_str()) {
        return Err(refuse(
            format!(
                "merged commit {merged_sha} first parent ({first_parent:?}) does not match expected baseline {baseline_sha}; ambiguous ownership"
            ),
            vec![],
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        return Err(refuse(
            format!("refusing rollback during in-progress git operation: {op}"),
            vec![],
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    let changes = list_commit_changes(repo_dir, &baseline_sha, &merged_sha)?;
    if let Some((bad, path)) = changes
        .iter()
        .find(|(st, _)| !matches!(st, 'A' | 'M' | 'D' | 'T'))
    {
        return Err(refuse(
            format!("unsupported or ambiguous diff status '{bad}' for path `{path}`"),
            vec![path.clone()],
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    let dirty = list_dirty_paths(repo_dir)?;
    let mut conflicting_files: Vec<String> = changes
        .iter()
        .filter_map(|(_, path)| {
            if dirty.iter().any(|d| paths_overlap(path, d)) {
                Some(path.clone())
            } else {
                None
            }
        })
        .collect();
    for path in verify_target_paths_clean_for_commit(repo_dir, &merged_sha, &changes, true)? {
        if !conflicting_files.contains(&path) {
            conflicting_files.push(path);
        }
    }
    if !conflicting_files.is_empty() {
        return Err(refuse(
            "merged files overlap uncommitted, untracked, or ignored user changes".into(),
            conflicting_files,
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    let mut saved_patch: Option<String> = None;
    let mut saved_diag: Option<String> = None;
    if recovery_dir.is_some() {
        fs::create_dir_all(rec_dir)?;
        let p = rec_dir.join("merged.patch");
        let range = format!("{baseline_sha}..{merged_sha}");
        let out = Command::new("git")
            .args(["diff", "--binary", &range])
            .current_dir(repo_dir)
            .output()?;
        if out.status.success() {
            fs::write(&p, &out.stdout)?;
            saved_patch = Some(p.display().to_string());
        }
        let d = rec_dir.join("diagnostic.txt");
        fs::write(
            &d,
            format!(
                "AXON targeted rollback completed\nbaseline: {baseline_sha}\nrolled_back: {merged_sha}\nreverted_files: {:?}\n",
                changes.iter().map(|(_, p)| p).collect::<Vec<_>>()
            ),
        )?;
        saved_diag = Some(d.display().to_string());
    }

    // Re-verify full workspace/branch identity immediately before moving the target ref with CAS.
    let pre_cas_ws = capture_workspace_identity(repo_dir)?;
    if pre_cas_ws != current_ws {
        return Err(refuse(
            format!(
                "workspace or branch identity changed immediately before rollback ref update: expected=({}), observed=({})",
                current_ws.describe(),
                pre_cas_ws.describe()
            ),
            vec![],
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    // Move only the verified branch ref (or detached HEAD) via atomic compare-and-swap;
    // keep the entire staging area (index) and unrelated working-tree files untouched.
    let cas_out = match &current_ws.head {
        HeadIdentity::Symbolic { ref_name, .. } => Command::new("git")
            .args([
                "update-ref",
                "-m",
                "axon rollback",
                ref_name,
                &baseline_sha,
                &merged_sha,
            ])
            .current_dir(repo_dir)
            .output()?,
        HeadIdentity::Detached { .. } => Command::new("git")
            .args([
                "update-ref",
                "--no-deref",
                "-m",
                "axon rollback",
                "HEAD",
                &baseline_sha,
                &merged_sha,
            ])
            .current_dir(repo_dir)
            .output()?,
    };
    if !cas_out.status.success() {
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        return Err(refuse(
            format!("atomic CAS rollback ref update failed: {stderr}"),
            vec![],
            Some((&baseline_sha, &merged_sha)),
        ));
    }

    let mut reverted_files = Vec::with_capacity(changes.len());
    for (status, path) in &changes {
        match status {
            'A' => {
                git(repo_dir, &["rm", "-f", "-q", "--", path])?;
                remove_empty_parents(repo_dir, path);
            }
            'M' | 'D' | 'T' => {
                git(repo_dir, &["checkout", &baseline_sha, "--", path])?;
            }
            _ => unreachable!("status validated above"),
        }
        reverted_files.push(path.clone());
    }

    let after_ws = capture_workspace_identity(repo_dir)?;
    let expected_after_ws = current_ws.with_commit(baseline_sha.clone());
    if after_ws != expected_after_ws {
        return Err(GitOpError::GitFailed {
            args: "rollback_merge_verify_identity".into(),
            stderr: format!(
                "workspace identity mismatch after rollback: expected=({}), observed=({})",
                expected_after_ws.describe(),
                after_ws.describe()
            ),
        });
    }
    let post_conflicts =
        verify_target_paths_clean_for_commit(repo_dir, &baseline_sha, &changes, false)?;
    if !post_conflicts.is_empty() {
        return Err(GitOpError::GitFailed {
            args: "rollback_merge_verify_paths".into(),
            stderr: format!(
                "files or index did not match baseline {baseline_sha} after rollback: {post_conflicts:?}"
            ),
        });
    }
    if let Some(rp) = receipt_to_remove {
        let _ = fs::remove_file(rp);
    }

    Ok(RollbackReport {
        baseline_commit: baseline_sha,
        rolled_back_commit: merged_sha,
        reverted_files,
        patch_path: saved_patch,
        diagnostic_path: saved_diag,
    })
}

/// Best-effort cleanup of a temporary Git worktree.
pub fn remove_worktree(repo_dir: &Path, wt_dir: &Path) {
    let wt = wt_dir.to_string_lossy();
    let _ = Command::new("git")
        .args(["worktree", "remove", "--force", wt.as_ref()])
        .current_dir(repo_dir)
        .output();
}

/// Best-effort pruning of stale Git worktree metadata entries.
pub fn prune_worktrees(repo_dir: &Path) {
    let _ = Command::new("git")
        .args(["worktree", "prune"])
        .current_dir(repo_dir)
        .output();
}
