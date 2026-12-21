//! Parallel Git worktree isolation, patch preservation, and non-destructive targeted rollback.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;

use crate::dag::{SwarmError, norm_ci};

/// Outcome of merging a verified worker branch back into the repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SwarmMergeOutcome {
    Applied {
        merged_commit: String,
    },
    Conflict {
        patch_path: String,
        diagnostic: String,
    },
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

pub(crate) fn head_commit(repo_dir: &Path) -> Result<String, SwarmError> {
    git(repo_dir, &["rev-parse", "HEAD"])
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

pub(crate) fn remove_worktree(repo_dir: &Path, wt_dir: &Path) {
    let wt = wt_dir.to_string_lossy();
    let _ = Command::new("git")
        .args(["worktree", "remove", "--force", wt.as_ref()])
        .current_dir(repo_dir)
        .output();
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

/// Capture currently dirty tracked or untracked paths from `git status --porcelain`.
pub fn capture_tracked_dirty_files(repo_dir: &Path) -> Result<BTreeSet<String>, SwarmError> {
    let out = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        return Err(SwarmError::GitFailed {
            args: "status --porcelain".into(),
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
        });
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut dirty = BTreeSet::new();
    for line in text.lines() {
        if line.len() > 3 {
            let path = line[3..].trim().trim_matches('"').replace('\\', "/");
            if !path.is_empty() {
                dirty.insert(path);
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
    let owned_ci: BTreeSet<String> = swarm_owned_files.iter().map(|s| norm_ci(s)).collect();
    let overlapping: Vec<String> = dirty
        .into_iter()
        .filter(|p| owned_ci.contains(&norm_ci(p)))
        .collect();
    if overlapping.is_empty() {
        Ok(())
    } else {
        Err(SwarmError::UserEditOverlap { overlapping })
    }
}

/// Export binary diff patch for `base_commit..branch` into `patch_path`.
pub(crate) fn preserve_patch(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
) -> Result<(), SwarmError> {
    if let Some(parent) = patch_path.parent() {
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

/// Attempt `git merge --no-ff <branch>` without disturbing unrelated uncommitted user files.
pub(crate) fn merge_branch_safely(
    repo_dir: &Path,
    base_commit: &str,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
) -> Result<SwarmMergeOutcome, SwarmError> {
    let out = Command::new("git")
        .args(["merge", "--no-ff", "-m", commit_msg, branch])
        .current_dir(repo_dir)
        .output()?;
    if out.status.success() {
        let merged_commit = head_commit(repo_dir)?;
        return Ok(SwarmMergeOutcome::Applied { merged_commit });
    }
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
    let _ = Command::new("git")
        .args(["merge", "--abort"])
        .current_dir(repo_dir)
        .output();
    preserve_patch(repo_dir, base_commit, branch, patch_path)?;
    Ok(SwarmMergeOutcome::Conflict {
        patch_path: patch_path.display().to_string(),
        diagnostic: format!("{stdout} {stderr}").trim().to_string(),
    })
}

/// Non-destructive targeted rollback of swarm merges.
///
/// NEVER executes `git reset --hard` or `git clean -fd`.
/// 1. Confirms `HEAD == expected_merged_head`.
/// 2. Runs `git reset --mixed <pre_swarm_head>` (updating HEAD/index only, never touching user files).
/// 3. Restores ONLY files explicitly listed in `applied_owned_files`:
///    - If the file existed in `pre_swarm_head`, restores it via `git checkout <pre_swarm_head> -- <file>`.
///    - If the file was newly created by the swarm (absent from `pre_swarm_head`), deletes only that file.
pub fn targeted_rollback(
    repo_dir: &Path,
    pre_swarm_head: &str,
    expected_merged_head: &str,
    applied_owned_files: &BTreeSet<String>,
) -> Result<(), SwarmError> {
    let current = head_commit(repo_dir)?;
    if current != expected_merged_head {
        return Err(SwarmError::Invariant(format!(
            "refusing targeted rollback: HEAD moved from {expected_merged_head} to {current}"
        )));
    }

    // Move HEAD and index back without overwriting working-tree user files.
    git(repo_dir, &["reset", "--mixed", pre_swarm_head])?;

    for rel in applied_owned_files {
        let spec = format!("{pre_swarm_head}:{rel}");
        let existed_at_base = Command::new("git")
            .args(["cat-file", "-e", &spec])
            .current_dir(repo_dir)
            .status()
            .is_ok_and(|s| s.success());
        if existed_at_base {
            git(repo_dir, &["checkout", pre_swarm_head, "--", rel])?;
        } else {
            let abs = repo_dir.join(rel);
            if abs.exists() && abs.is_file() {
                fs::remove_file(abs)?;
            }
        }
    }
    Ok(())
}
