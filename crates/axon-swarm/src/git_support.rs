//! Git plumbing shared by CLI and Swarm. Callers own the dirty-path policy,
//! worktree ownership, refusal diagnostics and rollback strategy.

use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GitError {
    #[error("git command failed (`git {args}`): {stderr}")]
    GitFailed { args: String, stderr: String },
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("timed out acquiring merge lock {0}")]
    LockTimeout(PathBuf),
    #[error("serialize merge receipt: {0}")]
    Receipt(#[from] serde_json::Error),
}

#[derive(Debug)]
pub struct RepoMergeLock {
    path: PathBuf,
}

impl RepoMergeLock {
    pub fn acquire(repo_dir: &Path) -> Result<Self, GitError> {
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
                Err(e) => return Err(GitError::Io(e)),
            }
        }
        Err(GitError::LockTimeout(lock_path))
    }
}

impl Drop for RepoMergeLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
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

/// Execute Git without stripping whitespace from paths or binary output.
pub fn git_bytes(repo_dir: &Path, args: &[&str]) -> Result<Vec<u8>, GitError> {
    let out = Command::new("git")
        .args(args)
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(GitError::GitFailed {
            args: args.join(" "),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    Ok(out.stdout)
}

/// Execute `git` inside `repo_dir` and return trimmed stdout.
pub fn git(repo_dir: &Path, args: &[&str]) -> Result<String, GitError> {
    let raw = git_bytes(repo_dir, args)?;
    Ok(String::from_utf8_lossy(&raw).trim().to_string())
}

pub fn git_dir_path(repo_dir: &Path) -> Result<PathBuf, GitError> {
    let raw = git(repo_dir, &["rev-parse", "--git-dir"])?;
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        Ok(p)
    } else {
        Ok(repo_dir.join(p))
    }
}

pub fn resolve_commit(repo_dir: &Path, rev: &str) -> Result<String, GitError> {
    let spec = format!("{rev}^{{commit}}");
    git(repo_dir, &["rev-parse", "--verify", &spec])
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

fn canonicalize_git_path(repo_dir: &Path, raw: &str) -> Result<PathBuf, GitError> {
    let p = PathBuf::from(raw);
    let abs = if p.is_absolute() { p } else { repo_dir.join(p) };
    Ok(clean_display_path(fs::canonicalize(abs)?))
}

/// Capture canonical repository, worktree, git-dir, branch/detached, and commit identity.
pub fn capture_workspace_identity(repo_dir: &Path) -> Result<WorkspaceIdentity, GitError> {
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

pub fn merge_receipt_path(git_dir: &Path, merged_commit: &str) -> PathBuf {
    git_dir
        .join("axon-recovery")
        .join("merge-receipts")
        .join(format!("{merged_commit}.json"))
}

pub fn write_merge_receipt(receipt: &MergeReceipt) -> Result<(), GitError> {
    let path = merge_receipt_path(&receipt.git_dir, &receipt.merged_commit);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(receipt)?;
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

pub fn read_head_identity(repo_dir: &Path) -> Result<HeadIdentity, GitError> {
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

fn parse_single_index_entry(raw: &[u8]) -> Result<Option<(String, String)>, GitError> {
    let entries: Vec<&[u8]> = raw.split(|&b| b == 0).filter(|s| !s.is_empty()).collect();
    if entries.is_empty() {
        return Ok(None);
    }
    if entries.len() > 1 {
        return Err(GitError::GitFailed {
            args: "ls-files --stage".into(),
            stderr: "multiple index entries (unmerged or ambiguous path)".into(),
        });
    }
    let line = String::from_utf8_lossy(entries[0]);
    let (meta, _) = line.split_once('\t').ok_or_else(|| GitError::GitFailed {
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
pub fn verify_target_paths_clean_for_commit(
    repo_dir: &Path,
    commit_sha: &str,
    changes: &[(char, String)],
    is_rollback: bool,
    overlaps_dirty: impl Fn(&str) -> bool,
) -> Result<Vec<String>, GitError> {
    let mut conflicts = Vec::new();
    for (status, path) in changes {
        if overlaps_dirty(path) {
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

pub fn has_in_progress_git_op(repo_dir: &Path) -> Result<Option<&'static str>, GitError> {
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

pub fn list_commit_changes(
    repo_dir: &Path,
    from_sha: &str,
    to_sha: &str,
) -> Result<Vec<(char, String)>, GitError> {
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
    parse_commit_changes(&raw).map_err(|stderr| GitError::GitFailed {
        args: format!("diff-tree {from_sha} {to_sha}"),
        stderr: stderr.to_string(),
    })
}

pub fn remove_empty_parents(repo_dir: &Path, rel: &str) {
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

pub fn effective_refusal_patch_path(repo_dir: &Path, patch_path: &Path) -> PathBuf {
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

/// Read the current `HEAD` commit SHA.
pub fn head_commit(repo_dir: &Path) -> Result<String, GitError> {
    git(repo_dir, &["rev-parse", "HEAD"])
}

/// Stage all files and commit with `msg`, returning the full commit SHA.
pub fn commit_all(repo_dir: &Path, msg: &str) -> Result<String, GitError> {
    git(repo_dir, &["add", "-A"])?;
    git(repo_dir, &["commit", "-m", msg])?;
    head_commit(repo_dir)
}

/// Return true if tracked or untracked files differ from `HEAD`.
pub fn is_dirty_tracked(repo_dir: &Path) -> Result<bool, GitError> {
    let out = git(repo_dir, &["status", "--porcelain"])?;
    Ok(!out.is_empty())
}

/// Create an isolated Git worktree on a new branch rooted at `base_commit`.
pub fn create_worktree(
    repo_dir: &Path,
    wt_dir: &Path,
    branch: &str,
    base_commit: &str,
) -> Result<(), GitError> {
    let wt = wt_dir.to_string_lossy();
    git(
        repo_dir,
        &["worktree", "add", "-b", branch, wt.as_ref(), base_commit],
    )?;
    Ok(())
}

/// Parse NUL-delimited `git diff-tree -r --name-status --no-renames -z` output into
/// `(status, normalized_path)` pairs.
///
/// Reject incomplete records instead of returning a partial change list.
pub fn parse_commit_changes(raw: &[u8]) -> Result<Vec<(char, String)>, &'static str> {
    const MALFORMED: &str = "malformed NUL-delimited diff-tree output";
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let records = raw.strip_suffix(&[0]).ok_or(MALFORMED)?;
    let mut tokens = records.split(|&b| b == 0);
    let mut changes = Vec::new();
    while let Some(status) = tokens.next() {
        let [code] = status else {
            return Err(MALFORMED);
        };
        let path = tokens.next().filter(|p| !p.is_empty()).ok_or(MALFORMED)?;
        let path = String::from_utf8_lossy(path).replace('\\', "/");
        changes.push((char::from(*code), path));
    }
    Ok(changes)
}

#[cfg(test)]
mod tests {
    use super::parse_commit_changes;

    #[test]
    fn parse_commit_changes_empty_input() {
        assert_eq!(parse_commit_changes(b""), Ok(Vec::new()));
    }

    #[test]
    fn parse_commit_changes_valid_entries() {
        assert_eq!(
            parse_commit_changes(b"M\0one.txt\0A\0two.txt\0"),
            Ok(vec![
                ('M', "one.txt".to_string()),
                ('A', "two.txt".to_string()),
            ])
        );
    }

    #[test]
    fn parse_commit_changes_trailing_status_without_path_errors() {
        assert!(parse_commit_changes(b"M\0one.txt\0A\0").is_err());
    }

    #[test]
    fn parse_commit_changes_rejects_unterminated_paths_and_empty_fields() {
        for raw in [
            b"M\0partial".as_slice(),
            b"M\0one\0A\0partial",
            b"M\0\0A\0\0",
            b"\0one\0",
            b"M\0file\0\0",
        ] {
            assert!(parse_commit_changes(raw).is_err(), "{raw:?}");
        }
    }

    #[test]
    fn real_diff_and_receipt_round_trip() {
        use super::*;
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        crate::worktree::init_temp_git_repo(repo).unwrap();
        fs::write(repo.join("one.txt"), "v1").unwrap();
        let before = commit_all(repo, "base").unwrap();
        fs::write(repo.join("one.txt"), "v2").unwrap();
        fs::write(repo.join("two words.txt"), "added").unwrap();
        let after = commit_all(repo, "change").unwrap();
        assert_eq!(
            list_commit_changes(repo, &before, &after).unwrap(),
            vec![('M', "one.txt".into()), ('A', "two words.txt".into())]
        );
        let ws = capture_workspace_identity(repo).unwrap();
        assert_eq!(
            normalize_fs_path(repo),
            normalize_fs_path(&ws.worktree_root)
        );
        let path = ws.git_dir.join("axon-merge.lock");
        let guard = RepoMergeLock::acquire(repo).unwrap();
        assert!(path.is_file());
        drop(guard);
        assert!(!path.exists());
        let receipt = MergeReceipt {
            repo_common_dir: ws.repo_common_dir,
            worktree_root: ws.worktree_root,
            git_dir: ws.git_dir,
            baseline_commit: before,
            merged_commit: after.clone(),
            target_head: ws.head,
        };
        let path = merge_receipt_path(&receipt.git_dir, &after);
        assert_eq!(load_merge_receipt(&receipt.git_dir, &after).unwrap(), None);
        write_merge_receipt(&receipt).unwrap();
        assert_eq!(
            load_merge_receipt(&receipt.git_dir, &after)
                .unwrap()
                .as_ref(),
            Some(&receipt)
        );
        fs::write(path, "{").unwrap();
        assert!(
            load_merge_receipt(&receipt.git_dir, &after)
                .unwrap_err()
                .contains("corrupt merge receipt")
        );
    }
}
