//! Parallel Git worktree isolation, atomic CAS merge, patch preservation,
//! and non-destructive targeted rollback.

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use crate::dag::{SwarmError, norm_ci};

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
    let ac = norm_ci(a);
    let bc = norm_ci(b);
    ac == bc || ac.starts_with(&format!("{bc}/")) || bc.starts_with(&format!("{ac}/"))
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

/// Capture currently dirty tracked or untracked paths from `git status --porcelain=v1 -z -uall`.
pub fn capture_tracked_dirty_files(repo_dir: &Path) -> Result<BTreeSet<String>, SwarmError> {
    let raw = git_bytes(repo_dir, &["status", "--porcelain=v1", "-z", "-uall"])?;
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

/// Attempt atomic CAS merge of `branch` onto `expected_head` without disturbing unrelated
/// staged, unstaged, or untracked user files.
pub(crate) fn merge_branch_safely(
    repo_dir: &Path,
    patch_base: &str,
    expected_head: &str,
    branch: &str,
    patch_path: &Path,
    commit_msg: &str,
) -> Result<SwarmMergeOutcome, SwarmError> {
    let _lock = SwarmMergeLock::acquire(repo_dir)?;
    let expected_sha = resolve_commit(repo_dir, expected_head)?;
    let branch_sha = resolve_commit(repo_dir, branch)?;

    let current = head_commit(repo_dir)?;
    if current != expected_sha {
        preserve_patch(repo_dir, patch_base, branch, patch_path)?;
        return Ok(SwarmMergeOutcome::Drifted {
            expected_head: expected_sha,
            observed_head: current,
            patch_path: patch_path.display().to_string(),
            diagnostic: format!("HEAD drifted before swarm merge (branch={branch})"),
        });
    }

    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        preserve_patch(repo_dir, patch_base, branch, patch_path)?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: patch_path.display().to_string(),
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
        preserve_patch(repo_dir, patch_base, branch, patch_path)?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: patch_path.display().to_string(),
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
    let dirty = capture_tracked_dirty_files(repo_dir)?;
    let overlapping: Vec<String> = changes
        .iter()
        .filter_map(|(_, p)| {
            if dirty.iter().any(|d| paths_overlap(p, d)) {
                Some(p.clone())
            } else {
                None
            }
        })
        .collect();
    if !overlapping.is_empty() {
        preserve_patch(repo_dir, patch_base, branch, patch_path)?;
        return Ok(SwarmMergeOutcome::Conflict {
            patch_path: patch_path.display().to_string(),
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

    let sym_out = Command::new("git")
        .args(["symbolic-ref", "-q", "HEAD"])
        .current_dir(repo_dir)
        .output()?;
    let cas_out = if sym_out.status.success() {
        let target_ref = String::from_utf8_lossy(&sym_out.stdout).trim().to_string();
        Command::new("git")
            .args([
                "update-ref",
                "-m",
                commit_msg,
                &target_ref,
                &merged_commit,
                &expected_sha,
            ])
            .current_dir(repo_dir)
            .output()?
    } else {
        Command::new("git")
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
            .output()?
    };

    if !cas_out.status.success() {
        let observed = head_commit(repo_dir)?;
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        preserve_patch(repo_dir, patch_base, branch, patch_path)?;
        return Ok(SwarmMergeOutcome::Drifted {
            expected_head: expected_sha,
            observed_head: observed,
            patch_path: patch_path.display().to_string(),
            diagnostic: format!("atomic CAS rejected swarm merge: {stderr}"),
        });
    }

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
    let _lock = SwarmMergeLock::acquire(repo_dir)?;
    let baseline_sha = resolve_commit(repo_dir, pre_swarm_head)?;
    let merged_sha = resolve_commit(repo_dir, expected_merged_head)?;
    let current = head_commit(repo_dir)?;
    if current != merged_sha {
        return Err(SwarmError::Invariant(format!(
            "refusing targeted rollback: HEAD moved from {merged_sha} to {current}"
        )));
    }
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
    let overlapping: Vec<String> = dirty
        .into_iter()
        .filter(|d| {
            applied_owned_files.iter().any(|o| paths_overlap(d, o))
                || changes.iter().any(|(_, p)| paths_overlap(d, p))
        })
        .collect();
    if !overlapping.is_empty() {
        return Err(SwarmError::UserEditOverlap { overlapping });
    }

    // Move HEAD only, preserving all unrelated staged, unstaged, and untracked user work.
    git(repo_dir, &["reset", "--soft", &baseline_sha])?;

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
    Ok(())
}
