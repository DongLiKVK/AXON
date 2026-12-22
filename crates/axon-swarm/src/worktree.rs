//! Parallel Git worktree isolation, atomic CAS merge, patch preservation,
//! and non-destructive targeted rollback.

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::dag::{SwarmError, norm_ci};

const WORKTREE_OWNER_STAMP: &str = "axon-worktree-owner.json";

/// Outcome of merging a verified worker branch back into the repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SwarmMergeOutcome {
    Applied {
        merged_commit: String,
    },
    Drifted {
        expected_head: String,
        observed_head: String,
        patch_path: String,
        diagnostic: String,
    },
    Conflict {
        patch_path: String,
        diagnostic: String,
    },
}

struct SwarmMergeLock {
    path: PathBuf,
}

impl SwarmMergeLock {
    fn acquire(repo_dir: &Path) -> Result<Self, SwarmError> {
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
                Err(e) => return Err(SwarmError::Io(e)),
            }
        }
        Err(SwarmError::Invariant(format!(
            "timed out acquiring swarm merge lock {}",
            lock_path.display()
        )))
    }
}

impl Drop for SwarmMergeLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub(crate) fn git(repo_dir: &Path, args: &[&str]) -> Result<String, SwarmError> {
    let out = Command::new("git")
        .args(args)
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(SwarmError::GitFailed {
            args: args.join(" "),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn git_bytes(repo_dir: &Path, args: &[&str]) -> Result<Vec<u8>, SwarmError> {
    let out = Command::new("git")
        .args(args)
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(SwarmError::GitFailed {
            args: args.join(" "),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    Ok(out.stdout)
}

fn git_dir_path(repo_dir: &Path) -> Result<PathBuf, SwarmError> {
    let raw = git(repo_dir, &["rev-parse", "--git-dir"])?;
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        Ok(p)
    } else {
        Ok(repo_dir.join(p))
    }
}

fn resolve_commit(repo_dir: &Path, rev: &str) -> Result<String, SwarmError> {
    let spec = format!("{rev}^{{commit}}");
    git(repo_dir, &["rev-parse", "--verify", &spec])
}

fn paths_overlap(a: &str, b: &str) -> bool {
    let ac = norm_ci(a).trim_end_matches('/').to_string();
    let bc = norm_ci(b).trim_end_matches('/').to_string();
    ac == bc || ac.starts_with(&format!("{bc}/")) || bc.starts_with(&format!("{ac}/"))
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

    pub fn matches_target_ref(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Symbolic { ref_name: a, .. }, Self::Symbolic { ref_name: b, .. }) => a == b,
            (Self::Detached { .. }, Self::Detached { .. }) => true,
            _ => false,
        }
    }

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
    pub fn matches_location_and_ref(&self, other: &Self) -> bool {
        self.repo_common_dir == other.repo_common_dir
            && self.worktree_root == other.worktree_root
            && self.git_dir == other.git_dir
            && self.head.matches_target_ref(&other.head)
    }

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
struct MergeReceipt {
    repo_common_dir: PathBuf,
    worktree_root: PathBuf,
    git_dir: PathBuf,
    baseline_commit: String,
    merged_commit: String,
    target_head: HeadIdentity,
}

fn normalize_fs_path(path: &Path) -> String {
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

fn canonicalize_git_path(repo_dir: &Path, raw: &str) -> Result<PathBuf, SwarmError> {
    let p = PathBuf::from(raw);
    let abs = if p.is_absolute() { p } else { repo_dir.join(p) };
    Ok(clean_display_path(fs::canonicalize(abs)?))
}

/// Capture canonical repository, worktree, git-dir, branch/detached, and commit identity.
pub fn capture_workspace_identity(repo_dir: &Path) -> Result<WorkspaceIdentity, SwarmError> {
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

fn merge_receipt_path(git_dir: &Path, merged_commit: &str) -> PathBuf {
    git_dir
        .join("axon-recovery")
        .join("merge-receipts")
        .join(format!("{merged_commit}.json"))
}

fn write_merge_receipt(receipt: &MergeReceipt) -> Result<(), SwarmError> {
    let path = merge_receipt_path(&receipt.git_dir, &receipt.merged_commit);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(receipt)
        .map_err(|e| SwarmError::Invariant(format!("serialize merge receipt: {e}")))?;
    fs::write(&path, json)?;
    Ok(())
}

fn load_merge_receipt(git_dir: &Path, merged_commit: &str) -> Result<Option<MergeReceipt>, String> {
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

fn read_head_identity(repo_dir: &Path) -> Result<HeadIdentity, SwarmError> {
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

fn parse_single_index_entry(raw: &[u8]) -> Result<Option<(String, String)>, SwarmError> {
    let entries: Vec<&[u8]> = raw.split(|&b| b == 0).filter(|s| !s.is_empty()).collect();
    if entries.is_empty() {
        return Ok(None);
    }
    if entries.len() > 1 {
        return Err(SwarmError::GitFailed {
            args: "ls-files --stage".into(),
            stderr: "multiple index entries (unmerged or ambiguous path)".into(),
        });
    }
    let line = String::from_utf8_lossy(entries[0]);
    let (meta, _) = line.split_once('\t').ok_or_else(|| SwarmError::GitFailed {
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

fn verify_target_paths_clean_for_commit(
    repo_dir: &Path,
    commit_sha: &str,
    changes: &[(char, String)],
    is_rollback: bool,
) -> Result<Vec<String>, SwarmError> {
    let dirty = capture_tracked_dirty_files(repo_dir)?;
    let mut conflicts = Vec::new();
    for (status, path) in changes {
        if dirty.iter().any(|d| paths_overlap(path, d)) {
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

fn has_in_progress_git_op(repo_dir: &Path) -> Result<Option<&'static str>, SwarmError> {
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

fn list_commit_changes(
    repo_dir: &Path,
    from_sha: &str,
    to_sha: &str,
) -> Result<Vec<(char, String)>, SwarmError> {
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
    Ok(changes)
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

pub(crate) fn head_commit(repo_dir: &Path) -> Result<String, SwarmError> {
    git(repo_dir, &["rev-parse", "HEAD"])
}

pub(crate) fn is_dirty_tracked(repo_dir: &Path) -> Result<bool, SwarmError> {
    let out = git(repo_dir, &["status", "--porcelain"])?;
    Ok(!out.is_empty())
}

pub(crate) fn init_temp_git_repo(repo_dir: &Path) -> Result<(), SwarmError> {
    git(repo_dir, &["init", "-b", "main"])?;
    git(repo_dir, &["config", "user.name", "AXON Swarm Test"])?;
    git(
        repo_dir,
        &["config", "user.email", "axon-swarm@example.invalid"],
    )?;
    git(repo_dir, &["config", "core.autocrlf", "false"])?;
    Ok(())
}

pub(crate) fn commit_all(repo_dir: &Path, msg: &str) -> Result<String, SwarmError> {
    git(repo_dir, &["add", "-A"])?;
    git(repo_dir, &["commit", "-m", msg])?;
    head_commit(repo_dir)
}

/// Ownership stamp tying a swarm worker thread to the exact Git worktree instance it created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmWorktreeOwnership {
    pub instance_id: String,
    pub run_id: String,
    pub task_id: String,
    pub repo_common_dir: PathBuf,
    pub worktree_root: PathBuf,
    pub worktree_git_dir: PathBuf,
    pub branch_ref: String,
    pub owner_pid: u32,
}

pub(crate) fn create_worktree(
    repo_dir: &Path,
    wt_dir: &Path,
    branch: &str,
    base_commit: &str,
) -> Result<(), SwarmError> {
    let wt = wt_dir.to_string_lossy();
    git(
        repo_dir,
        &["worktree", "add", "-b", branch, wt.as_ref(), base_commit],
    )?;
    Ok(())
}

/// Create a swarm worker worktree stamped with ownership metadata in its private Git admin dir.
pub fn create_owned_worktree(
    repo_dir: &Path,
    wt_dir: &Path,
    branch: &str,
    base_commit: &str,
    run_id: &str,
    task_id: &str,
) -> Result<SwarmWorktreeOwnership, SwarmError> {
    create_worktree(repo_dir, wt_dir, branch, base_commit)?;
    let ws = capture_workspace_identity(wt_dir)?;
    let branch_ref = if branch.starts_with("refs/heads/") {
        branch.to_string()
    } else {
        format!("refs/heads/{branch}")
    };
    let rec = SwarmWorktreeOwnership {
        instance_id: format!("swt_{}", Uuid::new_v4().simple()),
        run_id: run_id.to_string(),
        task_id: task_id.to_string(),
        repo_common_dir: ws.repo_common_dir,
        worktree_root: ws.worktree_root,
        worktree_git_dir: ws.git_dir.clone(),
        branch_ref,
        owner_pid: std::process::id(),
    };
    let json = serde_json::to_string_pretty(&rec)
        .map_err(|e| SwarmError::Invariant(format!("serialize swarm worktree stamp: {e}")))?;
    fs::write(ws.git_dir.join(WORKTREE_OWNER_STAMP), json)?;
    Ok(rec)
}

/// Remove a swarm worker worktree only after verifying registered secondary path, lock state,
/// branch ref, admin git-dir identity, and ownership stamp. Returns `Ok(true)` if removed or
/// `Ok(false)` if preserved because ownership could not be verified.
pub fn remove_owned_worktree(
    repo_dir: &Path,
    owner: &SwarmWorktreeOwnership,
    allow_force_self: bool,
) -> Result<bool, SwarmError> {
    let wt_norm = normalize_fs_path(&owner.worktree_root);
    let repo_norm = normalize_fs_path(repo_dir);
    if wt_norm == repo_norm {
        return Ok(false);
    }
    let out = Command::new("git")
        .args(["--no-optional-locks", "worktree", "list", "--porcelain"])
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Ok(false);
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let mut stanzas = Vec::new();
    let mut path_opt: Option<String> = None;
    let mut br_opt: Option<String> = None;
    let mut det = false;
    let mut locked = false;
    for line in raw.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            if let Some(p) = path_opt.take() {
                stanzas.push((p, br_opt.take(), det, locked));
            }
            det = false;
            locked = false;
        } else if let Some(p) = line.strip_prefix("worktree ") {
            if let Some(prev) = path_opt.take() {
                stanzas.push((prev, br_opt.take(), det, locked));
            }
            path_opt = Some(normalize_fs_path(Path::new(p.trim())));
            br_opt = None;
            det = false;
            locked = false;
        } else if let Some(b) = line.strip_prefix("branch ") {
            br_opt = Some(b.trim().to_string());
        } else if line == "detached" {
            det = true;
        } else if line == "locked" || line.starts_with("locked ") {
            locked = true;
        }
    }
    if let Some(p) = path_opt.take() {
        stanzas.push((p, br_opt.take(), det, locked));
    }
    let Some((_, branch_ref, detached, is_locked)) = stanzas
        .iter()
        .enumerate()
        .find(|(idx, (p, _, _, _))| *idx > 0 && p == &wt_norm)
        .map(|(_, s)| s)
    else {
        if !owner.worktree_root.exists() {
            let _ = Command::new("git")
                .args(["worktree", "prune"])
                .current_dir(repo_dir)
                .output();
        }
        return Ok(false);
    };
    if *is_locked
        || *detached
        || branch_ref.as_deref() != Some(owner.branch_ref.as_str())
        || owner.worktree_git_dir.join("locked").exists()
    {
        return Ok(false);
    }
    let Ok(live_ws) = capture_workspace_identity(&owner.worktree_root) else {
        return Ok(false);
    };
    if normalize_fs_path(&live_ws.repo_common_dir) != normalize_fs_path(&owner.repo_common_dir)
        || normalize_fs_path(&live_ws.worktree_root) != wt_norm
        || normalize_fs_path(&live_ws.git_dir) != normalize_fs_path(&owner.worktree_git_dir)
    {
        return Ok(false);
    }
    let Ok(stamp_raw) = fs::read_to_string(live_ws.git_dir.join(WORKTREE_OWNER_STAMP)) else {
        return Ok(false);
    };
    let Ok(stamp) = serde_json::from_str::<SwarmWorktreeOwnership>(&stamp_raw) else {
        return Ok(false);
    };
    if stamp.instance_id != owner.instance_id
        || stamp.run_id != owner.run_id
        || stamp.task_id != owner.task_id
        || stamp.branch_ref != owner.branch_ref
    {
        return Ok(false);
    }
    let dirty = capture_tracked_dirty_files(&owner.worktree_root)?;
    let use_force = if dirty.is_empty() {
        false
    } else if allow_force_self && owner.owner_pid == std::process::id() {
        true
    } else {
        return Ok(false);
    };
    let wt = owner.worktree_root.to_string_lossy();
    let mut args = vec!["worktree", "remove"];
    if use_force {
        args.push("--force");
    }
    args.push(wt.as_ref());
    let rm_out = Command::new("git")
        .args(&args)
        .current_dir(repo_dir)
        .output()?;
    if !rm_out.status.success() || owner.worktree_root.exists() {
        return Ok(false);
    }
    let _ = Command::new("git")
        .args(["worktree", "prune"])
        .current_dir(repo_dir)
        .output();
    Ok(true)
}

/// Capture all files changed between `base_commit` and `branch` using `--name-only`.
pub fn capture_changed_files(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
) -> Result<Vec<String>, SwarmError> {
    let range = format!("{base_commit}..{branch}");
    let out = git(repo_dir, &["diff", "--name-only", &range])?;
    Ok(out
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| l.replace('\\', "/"))
        .collect())
}

/// Capture currently dirty tracked, untracked, or ignored paths from
/// `git status --porcelain=v1 -z -uall --ignored=matching`.
pub fn capture_tracked_dirty_files(repo_dir: &Path) -> Result<BTreeSet<String>, SwarmError> {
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
    let tokens: Vec<&[u8]> = raw.split(|&b| b == 0).collect();
    let mut dirty = BTreeSet::new();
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
                dirty.insert(path);
            }
            if (x == b'R' || x == b'C' || y == b'R' || y == b'C') && i < tokens.len() {
                let orig = String::from_utf8_lossy(tokens[i]).replace('\\', "/");
                if !orig.is_empty() {
                    dirty.insert(orig);
                }
                i += 1;
            }
        }
    }
    Ok(dirty)
}

/// Check that zero uncommitted user edits overlap with `swarm_owned_files`.
pub(crate) fn check_no_user_edit_overlap(
    repo_dir: &Path,
    swarm_owned_files: &BTreeSet<String>,
) -> Result<(), SwarmError> {
    let dirty = capture_tracked_dirty_files(repo_dir)?;
    let overlapping: Vec<String> = dirty
        .into_iter()
        .filter(|p| swarm_owned_files.iter().any(|o| paths_overlap(p, o)))
        .collect();
    if overlapping.is_empty() {
        Ok(())
    } else {
        Err(SwarmError::UserEditOverlap { overlapping })
    }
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

/// Export binary diff patch for `base_commit..branch` into `patch_path`.
pub(crate) fn preserve_patch(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
) -> Result<(), SwarmError> {
    if let Some(parent) = patch_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let range = format!("{base_commit}..{branch}");
    let out = Command::new("git")
        .args(["diff", "--binary", &range])
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(SwarmError::GitFailed {
            args: format!("diff --binary {range}"),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    fs::write(patch_path, &out.stdout)?;
    Ok(())
}

/// Same as `merge_branch_safely_inner`, with an optional hook invoked immediately before the
/// ref update and final path re-verification (used by deterministic TOCTOU safety tests).
pub fn merge_branch_safely_with_hook(
    repo_dir: &Path,
    patch_base: &str,
    expected_head: &str,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
    pre_cas_hook: Option<&dyn Fn(&Path)>,
) -> Result<SwarmMergeOutcome, SwarmError> {
    merge_branch_safely_inner(
        repo_dir,
        patch_base,
        expected_head,
        None,
        branch,
        patch_path,
        commit_msg,
        pre_cas_hook,
    )
}

/// Same as [`merge_branch_safely_with_hook`], requiring an exact match against a previously
/// captured [`WorkspaceIdentity`] (repo, worktree, git-dir, branch/detached state, and commit).
#[allow(clippy::too_many_arguments)]
pub fn merge_branch_safely_with_identity(
    repo_dir: &Path,
    patch_base: &str,
    expected: &WorkspaceIdentity,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
    pre_cas_hook: Option<&dyn Fn(&Path)>,
) -> Result<SwarmMergeOutcome, SwarmError> {
    merge_branch_safely_inner(
        repo_dir,
        patch_base,
        expected.head.commit(),
        Some(expected),
        branch,
        patch_path,
        commit_msg,
        pre_cas_hook,
    )
}

#[allow(clippy::too_many_arguments)]
fn merge_branch_safely_inner(
    repo_dir: &Path,
    patch_base: &str,
    expected_head: &str,
    expected_identity: Option<&WorkspaceIdentity>,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
    pre_cas_hook: Option<&dyn Fn(&Path)>,
) -> Result<SwarmMergeOutcome, SwarmError> {
    let _lock = SwarmMergeLock::acquire(repo_dir)?;
    let expected_sha = resolve_commit(repo_dir, expected_head)?;
    let branch_sha = resolve_commit(repo_dir, branch)?;

    let save_refusal_patch = || -> Result<PathBuf, SwarmError> {
        let dest = effective_refusal_patch_path(repo_dir, patch_path);
        preserve_patch(repo_dir, patch_base, branch, &dest)?;
        Ok(dest)
    };

    let initial_ws = capture_workspace_identity(repo_dir)?;
    let initial_head = initial_ws.head.clone();
    if let Some(expected_ws) = expected_identity
        && &initial_ws != expected_ws
    {
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Drifted {
            expected_head: expected_sha,
            observed_head: initial_head.commit().to_string(),
            patch_path: saved.display().to_string(),
            diagnostic: format!(
                "workspace or branch identity changed before swarm merge: expected=({}), observed=({}), branch={branch}",
                expected_ws.describe(),
                initial_ws.describe()
            ),
        });
    }
    if initial_head.commit() != expected_sha {
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Drifted {
            expected_head: expected_sha,
            observed_head: initial_head.commit().to_string(),
            patch_path: saved.display().to_string(),
            diagnostic: format!(
                "HEAD drifted before swarm merge ({}, branch={branch})",
                initial_head.describe()
            ),
        });
    }

    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic: format!("refusing swarm merge during in-progress git operation: {op}"),
        });
    }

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
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic: format!("{stdout} {stderr}").trim().to_string(),
        });
    }
    let tree_oid = String::from_utf8_lossy(&merge_tree_out.stdout)
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    let changes = list_commit_changes(repo_dir, &expected_sha, &tree_oid)?;
    let overlapping =
        verify_target_paths_clean_for_commit(repo_dir, &expected_sha, &changes, false)?;
    if !overlapping.is_empty() {
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic: format!("user edits overlap swarm merge paths: {overlapping:?}"),
        });
    }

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

    let post_hook_ws = capture_workspace_identity(repo_dir)?;
    if post_hook_ws != initial_ws {
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Drifted {
            expected_head: expected_sha,
            observed_head: post_hook_ws.head.commit().to_string(),
            patch_path: saved.display().to_string(),
            diagnostic: format!(
                "HEAD branch, worktree, or commit changed before swarm CAS merge: initial=({}), observed=({})",
                initial_ws.describe(),
                post_hook_ws.describe()
            ),
        });
    }
    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic: format!("refusing swarm merge during late in-progress git operation: {op}"),
        });
    }
    let late_overlapping =
        verify_target_paths_clean_for_commit(repo_dir, &expected_sha, &changes, false)?;
    if !late_overlapping.is_empty() {
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: saved.display().to_string(),
            diagnostic: format!(
                "local files or index changed on swarm merge paths after preflight: {late_overlapping:?}"
            ),
        });
    }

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
        let observed = head_commit(repo_dir)?;
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        let saved = save_refusal_patch()?;
        return Ok(SwarmMergeOutcome::Drifted {
            expected_head: expected_sha,
            observed_head: observed,
            patch_path: saved.display().to_string(),
            diagnostic: format!("atomic CAS rejected swarm merge: {stderr}"),
        });
    }

    let receipt = MergeReceipt {
        repo_common_dir: initial_ws.repo_common_dir.clone(),
        worktree_root: initial_ws.worktree_root.clone(),
        git_dir: initial_ws.git_dir.clone(),
        baseline_commit: expected_sha.clone(),
        merged_commit: merged_commit.clone(),
        target_head: initial_head.clone(),
    };
    let _ = write_merge_receipt(&receipt);

    for (status, path) in &changes {
        match status {
            'D' => {
                git(repo_dir, &["rm", "-f", "-q", "--", path])?;
                remove_empty_parents(repo_dir, path);
            }
            'A' | 'M' | 'T' => {
                git(repo_dir, &["checkout", &merged_commit, "--", path])?;
            }
            other => {
                return Err(SwarmError::Invariant(format!(
                    "unsupported swarm merge diff status '{other}' for path {path}"
                )));
            }
        }
    }

    Ok(SwarmMergeOutcome::Applied { merged_commit })
}

/// Non-destructive targeted rollback of swarm merges.
///
/// NEVER executes `git reset --hard`, `git reset --mixed`, or `git clean -fd`.
/// 1. Confirms `HEAD == expected_merged_head` and no in-progress Git op.
/// 2. Checks that neither `applied_owned_files` nor actual commit diff paths overlap any dirty user edits.
/// 3. Runs `git reset --soft <pre_swarm_head>` (updating HEAD only, preserving staged & unstaged user work).
/// 4. Reverts ONLY files changed between `pre_swarm_head` and `expected_merged_head`.
pub fn targeted_rollback(
    repo_dir: &Path,
    pre_swarm_head: &str,
    expected_merged_head: &str,
    applied_owned_files: &BTreeSet<String>,
) -> Result<(), SwarmError> {
    targeted_rollback_inner(
        repo_dir,
        pre_swarm_head,
        None,
        expected_merged_head,
        applied_owned_files,
    )
}

/// Non-destructive targeted rollback verifying repository, worktree, git-dir, branch/detached
/// identity, and persisted merge-receipt chain before atomically moving the ref via CAS.
pub fn targeted_rollback_with_identity(
    repo_dir: &Path,
    expected_baseline_identity: &WorkspaceIdentity,
    expected_merged_head: &str,
    applied_owned_files: &BTreeSet<String>,
) -> Result<(), SwarmError> {
    targeted_rollback_inner(
        repo_dir,
        expected_baseline_identity.head.commit(),
        Some(expected_baseline_identity),
        expected_merged_head,
        applied_owned_files,
    )
}

fn verify_receipt_chain(
    current_ws: &WorkspaceIdentity,
    baseline_sha: &str,
    merged_sha: &str,
) -> Result<Vec<PathBuf>, SwarmError> {
    let mut consumed = Vec::new();
    let mut cursor = merged_sha.to_string();
    let mut seen = BTreeSet::new();
    while cursor != baseline_sha {
        if !seen.insert(cursor.clone()) {
            return Err(SwarmError::Invariant(format!(
                "cycle detected in merge receipt chain while rolling back {merged_sha} to {baseline_sha}"
            )));
        }
        let receipt = match load_merge_receipt(&current_ws.git_dir, &cursor) {
            Ok(Some(r)) => r,
            Ok(None) => {
                // If no receipt exists for this commit, stop chain walk for legacy/synthetic merges.
                break;
            }
            Err(reason) => return Err(SwarmError::Invariant(reason)),
        };
        let valid = receipt.merged_commit == cursor
            && receipt.repo_common_dir == current_ws.repo_common_dir
            && receipt.worktree_root == current_ws.worktree_root
            && receipt.git_dir == current_ws.git_dir
            && receipt.target_head.matches_target_ref(&current_ws.head);
        if !valid {
            return Err(SwarmError::Invariant(format!(
                "refusing targeted rollback: merge receipt mismatch at {cursor} (receipt_target={}, observed={})",
                receipt.target_head.describe(),
                current_ws.describe()
            )));
        }
        consumed.push(merge_receipt_path(&current_ws.git_dir, &cursor));
        cursor = receipt.baseline_commit;
    }
    Ok(consumed)
}

fn targeted_rollback_inner(
    repo_dir: &Path,
    pre_swarm_head: &str,
    expected_identity: Option<&WorkspaceIdentity>,
    expected_merged_head: &str,
    applied_owned_files: &BTreeSet<String>,
) -> Result<(), SwarmError> {
    let _lock = SwarmMergeLock::acquire(repo_dir)?;
    let baseline_sha = resolve_commit(repo_dir, pre_swarm_head)?;
    let merged_sha = resolve_commit(repo_dir, expected_merged_head)?;
    let current_ws = capture_workspace_identity(repo_dir)?;
    let current = current_ws.head.commit().to_string();
    if current != merged_sha {
        return Err(SwarmError::Invariant(format!(
            "refusing targeted rollback: HEAD moved from {merged_sha} to {current}"
        )));
    }
    if let Some(expected_ws) = expected_identity
        && !current_ws.matches_location_and_ref(expected_ws)
    {
        return Err(SwarmError::Invariant(format!(
            "refusing targeted rollback: workspace/branch identity changed (expected={}, observed={})",
            expected_ws.describe(),
            current_ws.describe()
        )));
    }
    let consumed_receipts = verify_receipt_chain(&current_ws, &baseline_sha, &merged_sha)?;
    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        return Err(SwarmError::Invariant(format!(
            "refusing targeted rollback during in-progress git operation: {op}"
        )));
    }

    let changes = list_commit_changes(repo_dir, &baseline_sha, &merged_sha)?;
    if let Some((bad, path)) = changes
        .iter()
        .find(|(st, _)| !matches!(st, 'A' | 'M' | 'D' | 'T'))
    {
        return Err(SwarmError::Invariant(format!(
            "refusing targeted rollback: unsupported diff status '{bad}' for {path}"
        )));
    }

    let dirty = capture_tracked_dirty_files(repo_dir)?;
    let mut overlapping: Vec<String> = dirty
        .into_iter()
        .filter(|d| {
            applied_owned_files.iter().any(|o| paths_overlap(d, o))
                || changes.iter().any(|(_, p)| paths_overlap(d, p))
        })
        .collect();
    for path in verify_target_paths_clean_for_commit(repo_dir, &merged_sha, &changes, true)? {
        if !overlapping.contains(&path) {
            overlapping.push(path);
        }
    }
    if !overlapping.is_empty() {
        return Err(SwarmError::UserEditOverlap { overlapping });
    }

    let pre_cas_ws = capture_workspace_identity(repo_dir)?;
    if pre_cas_ws != current_ws {
        return Err(SwarmError::Invariant(format!(
            "refusing targeted rollback: workspace/branch identity changed before ref update (expected={}, observed={})",
            current_ws.describe(),
            pre_cas_ws.describe()
        )));
    }

    // Move only the verified branch ref (or detached HEAD) via atomic CAS.
    let cas_out = match &current_ws.head {
        HeadIdentity::Symbolic { ref_name, .. } => Command::new("git")
            .args([
                "update-ref",
                "-m",
                "axon swarm rollback",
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
                "axon swarm rollback",
                "HEAD",
                &baseline_sha,
                &merged_sha,
            ])
            .current_dir(repo_dir)
            .output()?,
    };
    if !cas_out.status.success() {
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        return Err(SwarmError::Invariant(format!(
            "atomic CAS targeted rollback failed: {stderr}"
        )));
    }

    for (status, rel) in &changes {
        match status {
            'A' => {
                git(repo_dir, &["rm", "-f", "-q", "--", rel])?;
                remove_empty_parents(repo_dir, rel);
            }
            'M' | 'D' | 'T' => {
                git(repo_dir, &["checkout", &baseline_sha, "--", rel])?;
            }
            _ => unreachable!("status validated above"),
        }
    }
    let after_ws = capture_workspace_identity(repo_dir)?;
    let expected_after_ws = current_ws.with_commit(baseline_sha.clone());
    if after_ws != expected_after_ws {
        return Err(SwarmError::Invariant(format!(
            "targeted rollback identity verification failed: expected=({}), observed=({})",
            expected_after_ws.describe(),
            after_ws.describe()
        )));
    }
    let post_conflicts =
        verify_target_paths_clean_for_commit(repo_dir, &baseline_sha, &changes, false)?;
    if !post_conflicts.is_empty() {
        return Err(SwarmError::Invariant(format!(
            "targeted rollback path/index verification failed against baseline {baseline_sha}: {post_conflicts:?}"
        )));
    }
    for rp in consumed_receipts {
        let _ = fs::remove_file(rp);
    }
    Ok(())
}
