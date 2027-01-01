//! Parallel Git worktree isolation, atomic CAS merge, patch preservation,
//! and non-destructive targeted rollback.

mod gate;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::dag::SwarmError;

use crate::git_support::{
    self, GitError, MergeReceipt, RepoMergeLock, effective_refusal_patch_path,
    has_in_progress_git_op, list_commit_changes, load_merge_receipt, merge_receipt_path,
    normalize_fs_path, remove_empty_parents, resolve_commit, write_merge_receipt,
};
pub use crate::git_support::{HeadIdentity, WorkspaceIdentity};

impl From<GitError> for SwarmError {
    fn from(value: GitError) -> Self {
        match value {
            GitError::Io(err) => Self::Io(err),
            GitError::GitFailed { args, stderr } => Self::GitFailed { args, stderr },
            GitError::LockTimeout(path) => Self::Invariant(format!(
                "timed out acquiring swarm merge lock {}",
                path.display()
            )),
            GitError::Receipt(e) => Self::Invariant(format!("serialize merge receipt: {e}")),
        }
    }
}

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

pub(crate) fn git(repo_dir: &Path, args: &[&str]) -> Result<String, SwarmError> {
    git_support::git(repo_dir, args).map_err(Into::into)
}

fn paths_overlap(a: &str, b: &str) -> bool {
    axon_core::path::paths_overlap(a, b)
}

/// Capture canonical repository, worktree, git-dir, branch/detached, and commit identity.
pub fn capture_workspace_identity(repo_dir: &Path) -> Result<WorkspaceIdentity, SwarmError> {
    git_support::capture_workspace_identity(repo_dir).map_err(Into::into)
}

fn verify_target_paths_clean_for_commit(
    repo_dir: &Path,
    commit_sha: &str,
    changes: &[(char, String)],
    is_rollback: bool,
) -> Result<Vec<String>, SwarmError> {
    let dirty = capture_tracked_dirty_files(repo_dir)?;
    git_support::verify_target_paths_clean_for_commit(
        repo_dir,
        commit_sha,
        changes,
        is_rollback,
        |path| dirty.iter().any(|d| paths_overlap(path, d)),
    )
    .map_err(Into::into)
}

pub(crate) fn head_commit(repo_dir: &Path) -> Result<String, SwarmError> {
    git_support::head_commit(repo_dir).map_err(Into::into)
}

pub(crate) fn is_dirty_tracked(repo_dir: &Path) -> Result<bool, SwarmError> {
    git_support::is_dirty_tracked(repo_dir).map_err(Into::into)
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
    git_support::commit_all(repo_dir, msg).map_err(Into::into)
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
    git_support::create_worktree(repo_dir, wt_dir, branch, base_commit).map_err(Into::into)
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
    let _gate_guard = gate::enter(repo_dir)?;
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
fn git_cmd() -> Command {
    let mut cmd = Command::new("git");
    axon_store::worktree_git::hide_console_window(&mut cmd);
    cmd
}

/// `Ok(false)` if preserved because ownership could not be verified.
pub fn remove_owned_worktree(
    repo_dir: &Path,
    owner: &SwarmWorktreeOwnership,
    allow_force_self: bool,
) -> Result<bool, SwarmError> {
    let _gate_guard = gate::enter(repo_dir)?;
    let wt_norm = normalize_fs_path(&owner.worktree_root);
    let repo_norm = normalize_fs_path(repo_dir);
    if wt_norm == repo_norm {
        return Ok(false);
    }
    let out = git_cmd()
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
            let _ = git_cmd()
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
    let rm_out = git_cmd().args(&args).current_dir(repo_dir).output()?;
    if !rm_out.status.success() || owner.worktree_root.exists() {
        return Ok(false);
    }
    let _ = git_cmd()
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
    axon_store::worktree_git::capture_tracked_dirty_files(repo_dir).map_err(Into::into)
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
    let out = git_cmd()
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

fn precheck_conflict_cache(
    repo_dir: &Path,
    expected_sha: &str,
    branch_sha: &str,
) -> Option<String> {
    use crate::worktree_conflict_cache::{ConflictProbeOutcome, WorktreeConflictCache};
    use std::sync::OnceLock;
    static CACHE: OnceLock<WorktreeConflictCache> = OnceLock::new();
    match CACHE
        .get_or_init(WorktreeConflictCache::new)
        .probe_conflict(repo_dir, expected_sha, branch_sha)
    {
        Ok(ConflictProbeOutcome::Conflict { diagnostic, .. }) => Some(diagnostic),
        _ => None,
    }
}

type MergeTreePlan = (String, Vec<(char, String)>);

fn resolve_merge_tree_and_changes(
    repo_dir: &Path,
    expected_sha: &str,
    branch_sha: &str,
) -> Result<Result<MergeTreePlan, String>, SwarmError> {
    if let Some(diagnostic) = precheck_conflict_cache(repo_dir, expected_sha, branch_sha) {
        return Ok(Err(diagnostic));
    }
    let out = git_cmd()
        .args(["merge-tree", "--write-tree", expected_sha, branch_sha])
        .current_dir(repo_dir)
        .output()?;
    if !out.status.success() {
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Ok(Err(format!("{stdout} {stderr}").trim().to_string()));
    }
    let tree_oid = String::from_utf8_lossy(&out.stdout)
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    let changes = list_commit_changes(repo_dir, expected_sha, &tree_oid)?;
    let overlapping =
        verify_target_paths_clean_for_commit(repo_dir, expected_sha, &changes, false)?;
    if !overlapping.is_empty() {
        return Ok(Err(format!(
            "user edits overlap swarm merge paths: {overlapping:?}"
        )));
    }
    Ok(Ok((tree_oid, changes)))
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
    let _lock = RepoMergeLock::acquire(repo_dir)?;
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

    // Only positive evidence can short-circuit the authoritative Git merge check.
    let (tree_oid, changes) =
        match resolve_merge_tree_and_changes(repo_dir, &expected_sha, &branch_sha)? {
            Ok(pair) => pair,
            Err(diagnostic) => {
                let saved = save_refusal_patch()?;
                return Ok(SwarmMergeOutcome::Conflict {
                    patch_path: saved.display().to_string(),
                    diagnostic,
                });
            }
        };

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
        HeadIdentity::Symbolic { ref_name, .. } => git_cmd()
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
        HeadIdentity::Detached { .. } => git_cmd()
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
    let _lock = RepoMergeLock::acquire(repo_dir)?;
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
        HeadIdentity::Symbolic { ref_name, .. } => git_cmd()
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
        HeadIdentity::Detached { .. } => git_cmd()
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
