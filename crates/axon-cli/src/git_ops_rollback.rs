//! Non-destructive targeted post-merge rollback helpers with workspace identity,
//! merge receipt, ancestry, overlap verification, and recovery artifact generation.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use axon_swarm::git_support::{
    HeadIdentity, RepoMergeLock, WorkspaceIdentity, git_dir_path, has_in_progress_git_op,
    list_commit_changes, load_merge_receipt, merge_receipt_path, read_head_identity,
    remove_empty_parents, resolve_commit,
};

use super::{
    GitOpError, RollbackReport, capture_workspace_identity, git, list_dirty_paths, paths_overlap,
    verify_target_paths_clean_for_commit,
};

struct RollbackContext<'a> {
    repo_dir: &'a Path,
    expected_baseline: &'a str,
    merged_commit: &'a str,
    rec_dir: &'a Path,
}

impl RollbackContext<'_> {
    fn refuse(
        &self,
        reason: String,
        conflicting_files: Vec<String>,
        patch_range: Option<(&str, &str)>,
    ) -> GitOpError {
        let mut saved_patch: Option<String> = None;
        let mut saved_diag: Option<String> = None;
        if fs::create_dir_all(self.rec_dir).is_ok() {
            if let Some((b, m)) = patch_range {
                let p = self.rec_dir.join("merged.patch");
                let range = format!("{b}..{m}");
                if let Ok(out) = axon_store::worktree_git::hide_console_window(
                    Command::new("git")
                        .args(["diff", "--binary", &range])
                        .current_dir(self.repo_dir),
                )
                .output()
                    && out.status.success()
                    && fs::write(&p, &out.stdout).is_ok()
                {
                    saved_patch = Some(p.display().to_string());
                }
            }
            let status_txt = git(self.repo_dir, &["status", "--porcelain=v1"]).unwrap_or_default();
            let current_txt = read_head_identity(self.repo_dir)
                .map(|h| h.describe())
                .unwrap_or_else(|_| "<unknown>".into());
            let diag = format!(
                "AXON rollback refused\nreason: {reason}\nexpected_baseline: {}\nmerged_commit: {}\ncurrent_head: {current_txt}\nconflicting_files: {conflicting_files:?}\npatch_path: {saved_patch:?}\ngit_status:\n{status_txt}\nrecovery: 1) inspect merged.patch; 2) check `git status` and `git branch --show-current`; 3) resolve overlapping edits or switch back to the original branch; 4) re-run `axon recover --rollback-merge <task-id>` or revert manually.\n",
                self.expected_baseline, self.merged_commit
            );
            let d = self.rec_dir.join("diagnostic.txt");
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
    }
}

struct ValidatedRollback {
    baseline_sha: String,
    merged_sha: String,
    current_ws: WorkspaceIdentity,
    receipt_to_remove: Option<PathBuf>,
    changes: Vec<(char, String)>,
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

fn validate_rollback_identity_and_receipt(
    ctx: &RollbackContext<'_>,
    expected_identity: Option<&WorkspaceIdentity>,
    baseline_sha: &str,
    merged_sha: &str,
) -> Result<(WorkspaceIdentity, Option<PathBuf>), GitOpError> {
    let current_ws = capture_workspace_identity(ctx.repo_dir)?;
    let current = current_ws.head.commit().to_string();
    if current != merged_sha {
        return Err(ctx.refuse(
            format!("HEAD moved from {merged_sha} to {current}; refusing rollback"),
            vec![],
            Some((baseline_sha, merged_sha)),
        ));
    }

    if let Some(expected_ws) = expected_identity
        && !current_ws.matches_location_and_ref(expected_ws)
    {
        return Err(ctx.refuse(
            format!(
                "workspace or branch identity changed before rollback: expected=({}), observed=({})",
                expected_ws.describe(),
                current_ws.describe()
            ),
            vec![],
            Some((baseline_sha, merged_sha)),
        ));
    }

    let receipt_to_remove = match load_merge_receipt(&current_ws.git_dir, merged_sha) {
        Ok(Some(receipt)) => {
            let valid = receipt.merged_commit == merged_sha
                && receipt.baseline_commit == baseline_sha
                && receipt.repo_common_dir == current_ws.repo_common_dir
                && receipt.worktree_root == current_ws.worktree_root
                && receipt.git_dir == current_ws.git_dir
                && receipt.target_head.matches_target_ref(&current_ws.head);
            if !valid {
                return Err(ctx.refuse(
                    format!(
                        "merge receipt mismatch before rollback: receipt_target={}, receipt_baseline={}, observed=({})",
                        receipt.target_head.describe(),
                        receipt.baseline_commit,
                        current_ws.describe()
                    ),
                    vec![],
                    Some((baseline_sha, merged_sha)),
                ));
            }
            Some(merge_receipt_path(&current_ws.git_dir, merged_sha))
        }
        Ok(None) => None,
        Err(reason) => {
            return Err(ctx.refuse(reason, vec![], Some((baseline_sha, merged_sha))));
        }
    };

    Ok((current_ws, receipt_to_remove))
}

fn validate_rollback_ancestry_and_changes(
    ctx: &RollbackContext<'_>,
    baseline_sha: &str,
    merged_sha: &str,
) -> Result<Vec<(char, String)>, GitOpError> {
    if baseline_sha == merged_sha {
        return Err(ctx.refuse(
            "expected_baseline equals merged_commit; ambiguous rollback target".into(),
            vec![],
            None,
        ));
    }

    let first_parent = git(
        ctx.repo_dir,
        &["rev-parse", "--verify", &format!("{merged_sha}^1")],
    )
    .ok();
    if first_parent.as_deref() != Some(baseline_sha) {
        return Err(ctx.refuse(
            format!(
                "merged commit {merged_sha} first parent ({first_parent:?}) does not match expected baseline {baseline_sha}; ambiguous ownership"
            ),
            vec![],
            Some((baseline_sha, merged_sha)),
        ));
    }

    if let Some(op) = has_in_progress_git_op(ctx.repo_dir)? {
        return Err(ctx.refuse(
            format!("refusing rollback during in-progress git operation: {op}"),
            vec![],
            Some((baseline_sha, merged_sha)),
        ));
    }

    let changes = list_commit_changes(ctx.repo_dir, baseline_sha, merged_sha)?;
    if let Some((bad, path)) = changes
        .iter()
        .find(|(st, _)| !matches!(st, 'A' | 'M' | 'D' | 'T'))
    {
        return Err(ctx.refuse(
            format!("unsupported or ambiguous diff status '{bad}' for path `{path}`"),
            vec![path.clone()],
            Some((baseline_sha, merged_sha)),
        ));
    }

    let dirty = list_dirty_paths(ctx.repo_dir)?;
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
    for path in verify_target_paths_clean_for_commit(ctx.repo_dir, merged_sha, &changes, true)? {
        if !conflicting_files.contains(&path) {
            conflicting_files.push(path);
        }
    }
    if !conflicting_files.is_empty() {
        return Err(ctx.refuse(
            "merged files overlap uncommitted, untracked, or ignored user changes".into(),
            conflicting_files,
            Some((baseline_sha, merged_sha)),
        ));
    }

    Ok(changes)
}

fn write_rollback_recovery_artifacts(
    ctx: &RollbackContext<'_>,
    baseline_sha: &str,
    merged_sha: &str,
    changes: &[(char, String)],
) -> Result<(Option<String>, Option<String>), GitOpError> {
    fs::create_dir_all(ctx.rec_dir)?;
    let mut saved_patch = None;
    let p = ctx.rec_dir.join("merged.patch");
    let range = format!("{baseline_sha}..{merged_sha}");
    let out = axon_store::worktree_git::hide_console_window(
        Command::new("git")
            .args(["diff", "--binary", &range])
            .current_dir(ctx.repo_dir),
    )
    .output()?;
    if out.status.success() {
        fs::write(&p, &out.stdout)?;
        saved_patch = Some(p.display().to_string());
    }
    let d = ctx.rec_dir.join("diagnostic.txt");
    fs::write(
        &d,
        format!(
            "AXON targeted rollback completed\nbaseline: {baseline_sha}\nrolled_back: {merged_sha}\nreverted_files: {:?}\n",
            changes.iter().map(|(_, p)| p).collect::<Vec<_>>()
        ),
    )?;
    Ok((saved_patch, Some(d.display().to_string())))
}

fn cas_update_rollback_ref(
    ctx: &RollbackContext<'_>,
    current_ws: &WorkspaceIdentity,
    baseline_sha: &str,
    merged_sha: &str,
) -> Result<(), GitOpError> {
    // Re-verify full workspace/branch identity immediately before moving the target ref with CAS.
    let pre_cas_ws = capture_workspace_identity(ctx.repo_dir)?;
    if pre_cas_ws != *current_ws {
        return Err(ctx.refuse(
            format!(
                "workspace or branch identity changed immediately before rollback ref update: expected=({}), observed=({})",
                current_ws.describe(),
                pre_cas_ws.describe()
            ),
            vec![],
            Some((baseline_sha, merged_sha)),
        ));
    }

    // Move only the verified branch ref (or detached HEAD) via atomic compare-and-swap;
    // keep the entire staging area (index) and unrelated working-tree files untouched.
    let cas_out = match &current_ws.head {
        HeadIdentity::Symbolic { ref_name, .. } => axon_store::worktree_git::hide_console_window(
            Command::new("git")
                .args([
                    "update-ref",
                    "-m",
                    "axon rollback",
                    ref_name,
                    baseline_sha,
                    merged_sha,
                ])
                .current_dir(ctx.repo_dir),
        )
        .output()?,
        HeadIdentity::Detached { .. } => axon_store::worktree_git::hide_console_window(
            Command::new("git")
                .args([
                    "update-ref",
                    "--no-deref",
                    "-m",
                    "axon rollback",
                    "HEAD",
                    baseline_sha,
                    merged_sha,
                ])
                .current_dir(ctx.repo_dir),
        )
        .output()?,
    };
    if !cas_out.status.success() {
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        return Err(ctx.refuse(
            format!("atomic CAS rollback ref update failed: {stderr}"),
            vec![],
            Some((baseline_sha, merged_sha)),
        ));
    }
    Ok(())
}

fn materialize_and_verify_rollback(
    repo_dir: &Path,
    plan: &ValidatedRollback,
) -> Result<Vec<String>, GitOpError> {
    let mut reverted_files = Vec::with_capacity(plan.changes.len());
    for (status, path) in &plan.changes {
        match status {
            'A' => {
                git(repo_dir, &["rm", "-f", "-q", "--", path])?;
                remove_empty_parents(repo_dir, path);
            }
            'M' | 'D' | 'T' => {
                git(repo_dir, &["checkout", &plan.baseline_sha, "--", path])?;
            }
            _ => unreachable!("status validated above"),
        }
        reverted_files.push(path.clone());
    }

    let after_ws = capture_workspace_identity(repo_dir)?;
    let expected_after_ws = plan.current_ws.with_commit(plan.baseline_sha.clone());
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
        verify_target_paths_clean_for_commit(repo_dir, &plan.baseline_sha, &plan.changes, false)?;
    if !post_conflicts.is_empty() {
        return Err(GitOpError::GitFailed {
            args: "rollback_merge_verify_paths".into(),
            stderr: format!(
                "files or index did not match baseline {} after rollback: {post_conflicts:?}",
                plan.baseline_sha
            ),
        });
    }
    if let Some(ref rp) = plan.receipt_to_remove {
        let _ = fs::remove_file(rp);
    }
    Ok(reverted_files)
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
    let ctx = RollbackContext {
        repo_dir,
        expected_baseline,
        merged_commit,
        rec_dir,
    };

    let baseline_sha = resolve_commit(repo_dir, expected_baseline).map_err(|e| {
        ctx.refuse(
            format!("failed to resolve expected baseline `{expected_baseline}`: {e}"),
            vec![],
            None,
        )
    })?;
    let merged_sha = resolve_commit(repo_dir, merged_commit).map_err(|e| {
        ctx.refuse(
            format!("failed to resolve merged commit `{merged_commit}`: {e}"),
            vec![],
            None,
        )
    })?;

    let (current_ws, receipt_to_remove) = validate_rollback_identity_and_receipt(
        &ctx,
        expected_identity,
        &baseline_sha,
        &merged_sha,
    )?;
    let changes = validate_rollback_ancestry_and_changes(&ctx, &baseline_sha, &merged_sha)?;
    let plan = ValidatedRollback {
        baseline_sha,
        merged_sha,
        current_ws,
        receipt_to_remove,
        changes,
    };

    let (saved_patch, saved_diag) = if recovery_dir.is_some() {
        write_rollback_recovery_artifacts(
            &ctx,
            &plan.baseline_sha,
            &plan.merged_sha,
            &plan.changes,
        )?
    } else {
        (None, None)
    };

    cas_update_rollback_ref(&ctx, &plan.current_ws, &plan.baseline_sha, &plan.merged_sha)?;
    let reverted_files = materialize_and_verify_rollback(repo_dir, &plan)?;

    Ok(RollbackReport {
        baseline_commit: plan.baseline_sha,
        rolled_back_commit: plan.merged_sha,
        reverted_files,
        patch_path: saved_patch,
        diagnostic_path: saved_diag,
    })
}
