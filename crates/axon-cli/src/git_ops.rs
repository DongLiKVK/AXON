//! Real Git worktree, baseline-drift, conflict preservation, and post-merge rollback helpers.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum GitOpError {
    #[error("git command failed (`git {args}`): {stderr}")]
    GitFailed { args: String, stderr: String },

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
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

/// Return true if tracked files have uncommitted edits relative to `HEAD`.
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

/// Save a candidate branch's diff against `base_commit` to `patch_path`.
pub fn preserve_patch(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
) -> Result<PathBuf, GitOpError> {
    if let Some(parent) = patch_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let range = format!("{base_commit}..{branch}");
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

/// Outcome of attempting to merge a candidate branch into `main`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeOutcome {
    Applied {
        merged_commit: String,
    },
    Conflict {
        patch_path: String,
        diagnostic: String,
    },
}

/// Attempt `git merge --no-ff <branch>` into `repo_dir`. On conflict, abort merge cleanly
/// (preserving any unrelated uncommitted user files) and export the candidate diff patch.
pub fn merge_branch_safely(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
) -> Result<MergeOutcome, GitOpError> {
    let out = Command::new("git")
        .args(["merge", "--no-ff", "-m", commit_msg, branch])
        .current_dir(repo_dir)
        .output()?;
    if out.status.success() {
        let merged_commit = head_commit(repo_dir)?;
        return Ok(MergeOutcome::Applied { merged_commit });
    }

    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let _ = Command::new("git")
        .args(["merge", "--abort"])
        .current_dir(repo_dir)
        .output();
    let saved = preserve_patch(repo_dir, base_commit, branch, patch_path)?;
    Ok(MergeOutcome::Conflict {
        patch_path: saved.display().to_string(),
        diagnostic: format!("{stdout} {stderr}").trim().to_string(),
    })
}

/// Roll back a just-applied merge commit back to `expected_baseline` only if `HEAD` is still the merged commit.
pub fn rollback_merge_to_baseline(
    repo_dir: &Path,
    expected_baseline: &str,
    merged_commit: &str,
) -> Result<(), GitOpError> {
    let current = head_commit(repo_dir)?;
    if current != merged_commit {
        return Err(GitOpError::GitFailed {
            args: "rollback_merge_to_baseline".into(),
            stderr: format!(
                "HEAD moved from {merged_commit} to {current}; refusing destructive reset"
            ),
        });
    }
    git(repo_dir, &["reset", "--hard", expected_baseline])?;
    Ok(())
}

/// Best-effort cleanup of a temporary Git worktree.
pub fn remove_worktree(repo_dir: &Path, wt_dir: &Path) {
    let wt = wt_dir.to_string_lossy();
    let _ = Command::new("git")
        .args(["worktree", "remove", "--force", wt.as_ref()])
        .current_dir(repo_dir)
        .output();
}
