//! Real Git worktree, atomic CAS baseline-drift protection, conflict preservation,
//! and non-destructive targeted post-merge rollback helpers.

use std::fs;
use std::path::{Path, PathBuf};

use thiserror::Error;

use axon_swarm::git_support::{self, GitError, git_bytes, git_dir_path};
pub use axon_swarm::git_support::{
    HeadIdentity, MergeReceipt, WorkspaceIdentity, load_merge_receipt, merge_receipt_path,
    normalize_fs_path,
};

#[path = "git_ops_merge.rs"]
mod git_ops_merge;
#[path = "git_ops_rollback.rs"]
mod git_ops_rollback;
#[path = "git_ops_worktree.rs"]
mod git_ops_worktree;

pub use git_ops_merge::{
    merge_branch_safely, merge_branch_safely_with_hook, merge_branch_safely_with_identity,
    preserve_patch,
};
pub use git_ops_rollback::{
    rollback_merge_to_baseline, rollback_merge_with_artifacts, rollback_merge_with_identity,
};
pub use git_ops_worktree::{
    WorktreeCleanupRecord, WorktreeCleanupStatus, WorktreeGuard, WorktreeInstanceRecord,
    WorktreePorcelainEntry, create_owned_worktree, create_worktree, is_pid_alive,
    load_persisted_worktree_cleanup, parse_worktree_porcelain, prune_worktrees, remove_worktree,
    safe_remove_owned_worktree,
};

impl From<GitError> for GitOpError {
    fn from(value: GitError) -> Self {
        match value {
            GitError::Io(err) => Self::Io(err),
            GitError::GitFailed { args, stderr } => Self::GitFailed { args, stderr },
            GitError::LockTimeout(path) => Self::GitFailed {
                args: "axon-merge.lock".into(),
                stderr: format!("timed out acquiring merge lock {}", path.display()),
            },
            GitError::Receipt(e) => Self::GitFailed {
                args: "write merge receipt".into(),
                stderr: e.to_string(),
            },
        }
    }
}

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

/// Execute `git` inside `repo_dir` and return trimmed stdout.
pub fn git(repo_dir: &Path, args: &[&str]) -> Result<String, GitOpError> {
    git_support::git(repo_dir, args).map_err(Into::into)
}

fn norm_ci(path: &str) -> String {
    path.replace('\\', "/")
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase()
}

/// Capture canonical repository, worktree, git-dir, branch/detached, and commit identity.
pub fn capture_workspace_identity(repo_dir: &Path) -> Result<WorkspaceIdentity, GitOpError> {
    git_support::capture_workspace_identity(repo_dir).map_err(Into::into)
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

/// Verify directly against the index, Git tree objects, and live disk bytes (including ignored
/// paths) that every path in `changes` matches `commit_sha` cleanly and has no unowned occupant.
fn verify_target_paths_clean_for_commit(
    repo_dir: &Path,
    commit_sha: &str,
    changes: &[(char, String)],
    is_rollback: bool,
) -> Result<Vec<String>, GitOpError> {
    let dirty = list_dirty_and_ignored_paths(repo_dir)?;
    git_support::verify_target_paths_clean_for_commit(
        repo_dir,
        commit_sha,
        changes,
        is_rollback,
        |path| dirty.iter().any(|d| paths_overlap(path, d)),
    )
    .map_err(Into::into)
}

fn paths_overlap(a: &str, b: &str) -> bool {
    let ac = norm_ci(a);
    let bc = norm_ci(b);
    ac == bc || ac.starts_with(&format!("{bc}/")) || bc.starts_with(&format!("{ac}/"))
}

fn list_dirty_paths(repo_dir: &Path) -> Result<Vec<String>, GitOpError> {
    list_dirty_and_ignored_paths(repo_dir)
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
    git_support::commit_all(repo_dir, msg).map_err(Into::into)
}

/// Read the current `HEAD` commit SHA.
pub fn head_commit(repo_dir: &Path) -> Result<String, GitOpError> {
    git_support::head_commit(repo_dir).map_err(Into::into)
}

/// Return true if tracked or untracked files differ from `HEAD`.
pub fn is_dirty_tracked(repo_dir: &Path) -> Result<bool, GitOpError> {
    git_support::is_dirty_tracked(repo_dir).map_err(Into::into)
}
