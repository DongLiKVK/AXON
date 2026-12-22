//! Real Git worktree, atomic CAS baseline-drift protection, conflict preservation,
//! and non-destructive targeted post-merge rollback helpers.

use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use thiserror::Error;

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
        .to_ascii_lowercase()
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
    let raw = git_bytes(repo_dir, &["status", "--porcelain=v1", "-z", "-uall"])?;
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
    Ok(paths)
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
    let _lock = RepoMergeLock::acquire(repo_dir)?;
    let expected_sha = resolve_commit(repo_dir, base_commit)?;
    let branch_sha = resolve_commit(repo_dir, branch)?;

    let current_head = head_commit(repo_dir)?;
    if current_head != expected_sha {
        let saved = preserve_patch(repo_dir, &expected_sha, branch, patch_path)?;
        let diagnostic = format!(
            "baseline drift detected before merge: expected_baseline={expected_sha}, observed_head={current_head}, branch={branch}"
        );
        let _ = write_merge_diagnostic(repo_dir, &saved, "drifted", &diagnostic);
        return Ok(MergeOutcome::Drifted {
            expected_baseline: expected_sha,
            observed_head: current_head,
            patch_path: saved.display().to_string(),
            diagnostic,
        });
    }

    if let Some(op) = has_in_progress_git_op(repo_dir)? {
        let saved = preserve_patch(repo_dir, &expected_sha, branch, patch_path)?;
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
        let saved = preserve_patch(repo_dir, &expected_sha, branch, patch_path)?;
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
    let dirty = list_dirty_paths(repo_dir)?;
    let overlapping: Vec<String> = changes
        .iter()
        .filter_map(|(_, path)| {
            if dirty.iter().any(|d| paths_overlap(path, d)) {
                Some(path.clone())
            } else {
                None
            }
        })
        .collect();
    if !overlapping.is_empty() {
        let saved = preserve_patch(repo_dir, &expected_sha, branch, patch_path)?;
        let diagnostic = format!(
            "refusing merge because local uncommitted files overlap candidate paths: {overlapping:?}"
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

    let sym_out = Command::new("git")
        .args(["symbolic-ref", "-q", "HEAD"])
        .current_dir(repo_dir)
        .output()?;
    let target_ref = if sym_out.status.success() {
        let r = String::from_utf8_lossy(&sym_out.stdout).trim().to_string();
        if r.is_empty() { None } else { Some(r) }
    } else {
        None
    };

    if let Some(hook) = pre_cas_hook {
        hook(repo_dir);
    }

    // Atomic compare-and-swap ref update guarded by Git's ref lock.
    let cas_out = if let Some(ref_name) = &target_ref {
        Command::new("git")
            .args([
                "update-ref",
                "-m",
                commit_msg,
                ref_name,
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
        let observed_head = head_commit(repo_dir)?;
        let stderr = String::from_utf8_lossy(&cas_out.stderr).trim().to_string();
        let saved = preserve_patch(repo_dir, &expected_sha, branch, patch_path)?;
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
            let current_txt = head_commit(repo_dir).unwrap_or_else(|_| "<unknown>".into());
            let diag = format!(
                "AXON rollback refused\nreason: {reason}\nexpected_baseline: {expected_baseline}\nmerged_commit: {merged_commit}\ncurrent_head: {current_txt}\nconflicting_files: {conflicting_files:?}\npatch_path: {saved_patch:?}\ngit_status:\n{status_txt}\nrecovery: inspect merged.patch and resolve overlapping edits manually before resetting.\n"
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

    let current = head_commit(repo_dir)?;
    if current != merged_sha {
        return Err(refuse(
            format!("HEAD moved from {merged_sha} to {current}; refusing rollback"),
            vec![],
            Some((&baseline_sha, &merged_sha)),
        ));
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
    let conflicting_files: Vec<String> = changes
        .iter()
        .filter_map(|(_, path)| {
            if dirty.iter().any(|d| paths_overlap(path, d)) {
                Some(path.clone())
            } else {
                None
            }
        })
        .collect();
    if !conflicting_files.is_empty() {
        return Err(refuse(
            "merged files overlap uncommitted or untracked user changes".into(),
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

    // Move HEAD only; keep the entire staging area (index) and working tree untouched.
    git(repo_dir, &["reset", "--soft", &baseline_sha])?;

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

    let after_head = head_commit(repo_dir)?;
    if after_head != baseline_sha {
        return Err(GitOpError::GitFailed {
            args: "rollback_merge_with_artifacts".into(),
            stderr: format!("expected HEAD {baseline_sha} after rollback, got {after_head}"),
        });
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
