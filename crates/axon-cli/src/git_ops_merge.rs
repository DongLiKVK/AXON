//! Patch preservation and atomic compare-and-swap branch merge helpers
//! with baseline-drift detection and non-destructive path materialization.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use axon_swarm::git_support::{
    HeadIdentity, MergeReceipt, RepoMergeLock, WorkspaceIdentity, effective_refusal_patch_path,
    has_in_progress_git_op, list_commit_changes, remove_empty_parents, resolve_commit,
    write_merge_receipt,
};

use super::{
    GitOpError, MergeOutcome, capture_workspace_identity, git, head_commit,
    verify_target_paths_clean_for_commit, write_merge_diagnostic,
};

struct MergeRequest<'a> {
    repo_dir: &'a Path,
    base_commit: &'a str,
    expected_identity: Option<&'a WorkspaceIdentity>,
    branch: &'a str,
    patch_path: &'a Path,
    commit_msg: &'a str,
    pre_cas_hook: Option<&'a dyn Fn(&Path)>,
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
    let diff_base = match axon_store::worktree_git::hide_console_window(
        Command::new("git")
            .args(["merge-base", base_commit, branch])
            .current_dir(repo_dir),
    )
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
    let out = axon_store::worktree_git::hide_console_window(
        Command::new("git")
            .args(["diff", "--binary", &range])
            .current_dir(repo_dir),
    )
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
    merge_branch_safely_inner(&MergeRequest {
        repo_dir,
        base_commit,
        expected_identity: None,
        branch,
        patch_path,
        commit_msg,
        pre_cas_hook,
    })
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
    merge_branch_safely_inner(&MergeRequest {
        repo_dir,
        base_commit: expected.head.commit(),
        expected_identity: Some(expected),
        branch,
        patch_path,
        commit_msg,
        pre_cas_hook,
    })
}

fn refuse_merge_drifted(
    req: &MergeRequest<'_>,
    expected_sha: &str,
    observed_head: String,
    diagnostic: String,
) -> Result<MergeOutcome, GitOpError> {
    let dest = effective_refusal_patch_path(req.repo_dir, req.patch_path);
    let saved = preserve_patch(req.repo_dir, expected_sha, req.branch, &dest)?;
    let _ = write_merge_diagnostic(req.repo_dir, &saved, "drifted", &diagnostic);
    Ok(MergeOutcome::Drifted {
        expected_baseline: expected_sha.to_string(),
        observed_head,
        patch_path: saved.display().to_string(),
        diagnostic,
    })
}

fn refuse_merge_conflict(
    req: &MergeRequest<'_>,
    expected_sha: &str,
    diagnostic: String,
) -> Result<MergeOutcome, GitOpError> {
    let dest = effective_refusal_patch_path(req.repo_dir, req.patch_path);
    let saved = preserve_patch(req.repo_dir, expected_sha, req.branch, &dest)?;
    let _ = write_merge_diagnostic(req.repo_dir, &saved, "conflict", &diagnostic);
    Ok(MergeOutcome::Conflict {
        patch_path: saved.display().to_string(),
        diagnostic,
    })
}

fn validate_initial_merge_state(
    req: &MergeRequest<'_>,
    expected_sha: &str,
) -> Result<Result<WorkspaceIdentity, MergeOutcome>, GitOpError> {
    let initial_ws = capture_workspace_identity(req.repo_dir)?;
    let initial_head = &initial_ws.head;
    if let Some(expected_ws) = req.expected_identity
        && (initial_ws.repo_common_dir != expected_ws.repo_common_dir
            || initial_ws.worktree_root != expected_ws.worktree_root
            || initial_ws.git_dir != expected_ws.git_dir
            || initial_ws.head != expected_ws.head)
    {
        let diagnostic = format!(
            "workspace/branch identity changed before merge: expected=({}), observed=({}), branch={}",
            expected_ws.describe(),
            initial_ws.describe(),
            req.branch
        );
        return Ok(Err(refuse_merge_drifted(
            req,
            expected_sha,
            initial_head.commit().to_string(),
            diagnostic,
        )?));
    }
    if initial_head.commit() != expected_sha {
        let diagnostic = format!(
            "baseline drift detected before merge: expected_baseline={expected_sha}, observed_head={}, branch={}",
            initial_head.describe(),
            req.branch
        );
        return Ok(Err(refuse_merge_drifted(
            req,
            expected_sha,
            initial_head.commit().to_string(),
            diagnostic,
        )?));
    }
    if let Some(op) = has_in_progress_git_op(req.repo_dir)? {
        let diagnostic = format!("refusing merge during in-progress git operation: {op}");
        return Ok(Err(refuse_merge_conflict(req, expected_sha, diagnostic)?));
    }
    Ok(Ok(initial_ws))
}

type MergeTreePlan = (String, Vec<(char, String)>);

fn compute_in_memory_merge_tree(
    req: &MergeRequest<'_>,
    expected_sha: &str,
    branch_sha: &str,
) -> Result<Result<MergeTreePlan, MergeOutcome>, GitOpError> {
    // Pure in-memory 3-way merge that never touches HEAD, index, or working tree.
    let merge_tree_out = axon_store::worktree_git::hide_console_window(
        Command::new("git")
            .args(["merge-tree", "--write-tree", expected_sha, branch_sha])
            .current_dir(req.repo_dir),
    )
    .output()?;
    if !merge_tree_out.status.success() {
        let stdout = String::from_utf8_lossy(&merge_tree_out.stdout)
            .trim()
            .to_string();
        let stderr = String::from_utf8_lossy(&merge_tree_out.stderr)
            .trim()
            .to_string();
        let diagnostic = format!("merge-tree conflict: {stdout} {stderr}")
            .trim()
            .to_string();
        return Ok(Err(refuse_merge_conflict(req, expected_sha, diagnostic)?));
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

    let changes = list_commit_changes(req.repo_dir, expected_sha, &tree_oid)?;
    let overlapping =
        verify_target_paths_clean_for_commit(req.repo_dir, expected_sha, &changes, false)?;
    if !overlapping.is_empty() {
        let diagnostic = format!(
            "refusing merge because local uncommitted or ignored files overlap candidate paths: {overlapping:?}"
        );
        return Ok(Err(refuse_merge_conflict(req, expected_sha, diagnostic)?));
    }
    Ok(Ok((tree_oid, changes)))
}

fn revalidate_pre_cas_state(
    req: &MergeRequest<'_>,
    initial_ws: &WorkspaceIdentity,
    expected_sha: &str,
    changes: &[(char, String)],
) -> Result<Option<MergeOutcome>, GitOpError> {
    // Re-validate full workspace/HEAD identity (repo + worktree + branch ref + commit),
    // in-progress ops, and live disk/index bytes on every target path immediately before CAS.
    let post_hook_ws = capture_workspace_identity(req.repo_dir)?;
    if post_hook_ws != *initial_ws {
        let diagnostic = format!(
            "HEAD branch, worktree, or commit changed before merge ref update: initial=({}), observed=({}), branch={}",
            initial_ws.describe(),
            post_hook_ws.describe(),
            req.branch
        );
        return Ok(Some(refuse_merge_drifted(
            req,
            expected_sha,
            post_hook_ws.head.commit().to_string(),
            diagnostic,
        )?));
    }
    if let Some(op) = has_in_progress_git_op(req.repo_dir)? {
        let diagnostic = format!("refusing merge during late in-progress git operation: {op}");
        return Ok(Some(refuse_merge_conflict(req, expected_sha, diagnostic)?));
    }
    let late_overlapping =
        verify_target_paths_clean_for_commit(req.repo_dir, expected_sha, changes, false)?;
    if !late_overlapping.is_empty() {
        let diagnostic = format!(
            "refusing merge because local files or index changed on candidate paths after preflight: {late_overlapping:?}"
        );
        return Ok(Some(refuse_merge_conflict(req, expected_sha, diagnostic)?));
    }
    Ok(None)
}

fn cas_update_merge_ref(
    req: &MergeRequest<'_>,
    initial_head: &HeadIdentity,
    expected_sha: &str,
    merged_commit: &str,
) -> Result<Option<MergeOutcome>, GitOpError> {
    // Atomic compare-and-swap ref update guarded by Git's ref lock on the verified original target.
    let cas_out = match initial_head {
        HeadIdentity::Symbolic { ref_name, .. } => axon_store::worktree_git::hide_console_window(
            Command::new("git")
                .args([
                    "update-ref",
                    "-m",
                    req.commit_msg,
                    ref_name,
                    merged_commit,
                    expected_sha,
                ])
                .current_dir(req.repo_dir),
        )
        .output()?,
        HeadIdentity::Detached { .. } => axon_store::worktree_git::hide_console_window(
            Command::new("git")
                .args([
                    "update-ref",
                    "--no-deref",
                    "-m",
                    req.commit_msg,
                    "HEAD",
                    merged_commit,
                    expected_sha,
                ])
                .current_dir(req.repo_dir),
        )
        .output()?,
    };
    if !cas_out.status.success() {
        let observed_head = head_commit(req.repo_dir)?;
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        let diagnostic = format!(
            "atomic CAS baseline drift rejected merge: expected_baseline={expected_sha}, observed_head={observed_head}, stderr={stderr}"
        );
        return Ok(Some(refuse_merge_drifted(
            req,
            expected_sha,
            observed_head,
            diagnostic,
        )?));
    }
    Ok(None)
}

fn materialize_merge_changes(
    repo_dir: &Path,
    patch_path: &Path,
    merged_commit: &str,
    changes: &[(char, String)],
) -> Result<(), GitOpError> {
    // Materialize ONLY the paths changed by the merge, leaving all unrelated user files untouched.
    for (status, path) in changes {
        let res = match status {
            'D' => {
                let r = git(repo_dir, &["rm", "-f", "-q", "--", path]);
                if r.is_ok() {
                    remove_empty_parents(repo_dir, path);
                }
                r
            }
            'A' | 'M' | 'T' => git(repo_dir, &["checkout", merged_commit, "--", path]),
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
    Ok(())
}

fn merge_branch_safely_inner(req: &MergeRequest<'_>) -> Result<MergeOutcome, GitOpError> {
    let _lock = RepoMergeLock::acquire(req.repo_dir)?;
    let expected_sha = resolve_commit(req.repo_dir, req.base_commit)?;
    let branch_sha = resolve_commit(req.repo_dir, req.branch)?;

    let initial_ws = match validate_initial_merge_state(req, &expected_sha)? {
        Ok(ws) => ws,
        Err(outcome) => return Ok(outcome),
    };
    let (tree_oid, changes) = match compute_in_memory_merge_tree(req, &expected_sha, &branch_sha)? {
        Ok(res) => res,
        Err(outcome) => return Ok(outcome),
    };

    // Create merge commit object in the object DB only (HEAD/index/worktree untouched).
    let merged_commit = git(
        req.repo_dir,
        &[
            "commit-tree",
            &tree_oid,
            "-p",
            &expected_sha,
            "-p",
            &branch_sha,
            "-m",
            req.commit_msg,
        ],
    )?;

    if let Some(hook) = req.pre_cas_hook {
        hook(req.repo_dir);
    }

    if let Some(outcome) = revalidate_pre_cas_state(req, &initial_ws, &expected_sha, &changes)? {
        return Ok(outcome);
    }
    if let Some(outcome) =
        cas_update_merge_ref(req, &initial_ws.head, &expected_sha, &merged_commit)?
    {
        return Ok(outcome);
    }

    // Persist applied-merge receipt inside <git-dir>/axon-recovery/merge-receipts so later
    // rollback can verify exact repository, worktree, and branch/detached ownership.
    let receipt = MergeReceipt {
        repo_common_dir: initial_ws.repo_common_dir.clone(),
        worktree_root: initial_ws.worktree_root.clone(),
        git_dir: initial_ws.git_dir.clone(),
        baseline_commit: expected_sha,
        merged_commit: merged_commit.clone(),
        target_head: initial_ws.head,
    };
    let _ = write_merge_receipt(&receipt);

    materialize_merge_changes(req.repo_dir, req.patch_path, &merged_commit, &changes)?;
    Ok(MergeOutcome::Applied { merged_commit })
}
