//! Isolated Git worktree creation and strict `ownedFiles` scope verification for daemon writers.
//!
//! Never modifies the user's main working tree, never auto-applies changes, and removes tainted
//! worktrees on out-of-scope or empty writer results.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde::Serialize;
use uuid::Uuid;

use crate::PoolError;

const MAX_OWNED_FILES: usize = 32;

/// Verified change summary returned for a retained isolated writer worktree.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeChangeReport {
    pub ok: bool,
    pub has_changes: bool,
    pub worktree_path: String,
    pub base_head: String,
    pub changed_files: Vec<String>,
    pub untracked_files: Vec<String>,
}

/// Handle to a detached Git worktree created strictly for one writer attempt.
#[derive(Debug, Clone)]
pub struct IsolatedWorktree {
    repo_root: PathBuf,
    parent_dir: PathBuf,
    worktree_path: PathBuf,
    base_head: String,
}

impl IsolatedWorktree {
    /// Create a fresh detached worktree from `repo_root`'s `HEAD` under `worktree_base_dir`.
    pub fn create(repo_root: &Path, worktree_base_dir: &Path) -> Result<Self, PoolError> {
        let canonical_repo = repo_root
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve workspace root".into()))?;
        let toplevel = git_out(
            &canonical_repo,
            "toplevel",
            &["rev-parse", "--path-format=absolute", "--show-toplevel"],
        )?;
        let canonical_top = Path::new(toplevel.trim_end_matches(['\r', '\n']))
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve git toplevel".into()))?;
        if canonical_top != canonical_repo || canonical_repo.parent().is_none() {
            return Err(PoolError::Worktree(
                "workspaceKey must be a Git repository root".into(),
            ));
        }

        let base_head = git_out(
            &canonical_repo,
            "HEAD",
            &["rev-parse", "--verify", "HEAD^{commit}"],
        )?
        .trim()
        .to_string();
        if !matches!(base_head.len(), 40 | 64) || !base_head.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(PoolError::Worktree("invalid repository HEAD".into()));
        }

        fs::create_dir_all(worktree_base_dir)?;
        let base_canon = worktree_base_dir
            .canonicalize()
            .map_err(|_| PoolError::Worktree("cannot resolve worktree base dir".into()))?;
        let short_id = Uuid::new_v4().simple().to_string();
        let parent_dir = base_canon.join(format!("wt_{}", &short_id[..12]));
        let worktree_path = parent_dir.join("repo");
        fs::create_dir(&parent_dir)?;

        let dos_wt = dos_git_path(&worktree_path)?;
        if let Err(err) = git_out(
            &canonical_repo,
            "worktree add",
            &[
                "worktree", "add", "--detach", "--quiet", &dos_wt, &base_head,
            ],
        ) {
            let _ = fs::remove_dir_all(&parent_dir);
            return Err(err);
        }

        Ok(Self {
            repo_root: canonical_repo,
            parent_dir,
            worktree_path,
            base_head,
        })
    }

    pub fn worktree_path(&self) -> &Path {
        &self.worktree_path
    }

    pub fn base_head(&self) -> &str {
        &self.base_head
    }

    /// Inspect `git status` and `git diff --numstat` in the isolated worktree and enforce `owned_files`.
    pub fn inspect_changes(
        &self,
        owned_files: &[String],
    ) -> Result<WorktreeChangeReport, PoolError> {
        let normalized_owned = validate_owned_files(owned_files)?;
        let raw_status = git_out(
            &self.worktree_path,
            "status",
            &[
                "status",
                "--porcelain=v1",
                "-z",
                "--no-renames",
                "--untracked-files=all",
                "--ignore-submodules=none",
            ],
        )?;
        let mut changed_files = Vec::new();
        let mut untracked_files = Vec::new();
        for entry in raw_status.split_terminator('\0') {
            if entry.len() < 4 || entry.as_bytes()[2] != b' ' {
                return Err(PoolError::Worktree("unexpected git status entry".into()));
            }
            let code = &entry[..2];
            let raw_path = &entry[3..];
            let norm = normalize_owned_path(raw_path)?;
            if !is_owned_match(&norm, &normalized_owned) {
                return Err(PoolError::Worktree(format!(
                    "writer modified out-of-scope file `{norm}`"
                )));
            }
            if code == "??" {
                untracked_files.push(norm);
            } else {
                changed_files.push(norm);
            }
        }
        changed_files.sort();
        changed_files.dedup();
        untracked_files.sort();
        untracked_files.dedup();

        if !changed_files.is_empty() {
            let diff_paths = tracked_numstat_paths(&self.worktree_path)?;
            for path in &changed_files {
                if !diff_paths.contains(path) {
                    return Err(PoolError::Worktree(format!(
                        "tracked file `{path}` has no content change"
                    )));
                }
            }
        }

        if changed_files.is_empty() && untracked_files.is_empty() {
            return Err(PoolError::Worktree("writer produced no changes".into()));
        }

        Ok(WorktreeChangeReport {
            ok: true,
            has_changes: true,
            worktree_path: dos_git_path(&self.worktree_path)?,
            base_head: self.base_head.clone(),
            changed_files,
            untracked_files,
        })
    }

    /// Best-effort removal of this isolated worktree and its wrapper directory.
    pub fn cleanup(&self) {
        if let Ok(wt_str) = dos_git_path(&self.worktree_path) {
            let _ = git_out(
                &self.repo_root,
                "worktree remove",
                &["worktree", "remove", "--force", &wt_str],
            );
        }
        let _ = fs::remove_dir_all(&self.parent_dir);
    }
}

/// Normalize and strictly validate one repository-relative `ownedFiles` entry.
pub fn normalize_owned_path(raw: &str) -> Result<String, PoolError> {
    if raw.contains('\0') || raw.chars().any(char::is_control) {
        return Err(PoolError::InvalidRequest(
            "unsafe control char in path".into(),
        ));
    }
    let replaced = raw.replace('\\', "/");
    let trimmed = replaced.trim_start_matches("./");
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.ends_with('/')
        || (trimmed.len() >= 2
            && trimmed.as_bytes()[0].is_ascii_alphabetic()
            && trimmed.as_bytes()[1] == b':')
    {
        return Err(PoolError::InvalidRequest(format!(
            "invalid owned path `{raw}`"
        )));
    }
    let mut parts = Vec::new();
    for part in trimmed.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(PoolError::InvalidRequest(format!(
                "invalid segment in path `{raw}`"
            )));
        }
        if part.ends_with('.') || part.ends_with(' ') || part.eq_ignore_ascii_case(".git") {
            return Err(PoolError::InvalidRequest(format!(
                "disallowed segment in path `{raw}`"
            )));
        }
        let upper = part.to_ascii_uppercase();
        let device = upper.split('.').next().unwrap_or_default();
        if matches!(device, "NUL" | "PRN" | "AUX" | "CON")
            || ((device.starts_with("COM") || device.starts_with("LPT"))
                && device.len() == 4
                && device.as_bytes()[3].is_ascii_digit())
        {
            return Err(PoolError::InvalidRequest(format!(
                "reserved device name in path `{raw}`"
            )));
        }
        parts.push(part);
    }
    Ok(parts.join("/"))
}

/// Validate `1..=32` non-overlapping normalized `ownedFiles` paths.
pub fn validate_owned_files(owned: &[String]) -> Result<Vec<String>, PoolError> {
    if owned.is_empty() || owned.len() > MAX_OWNED_FILES {
        return Err(PoolError::InvalidRequest(format!(
            "ownedFiles must contain 1 to {MAX_OWNED_FILES} paths"
        )));
    }
    let mut out = Vec::with_capacity(owned.len());
    for raw in owned {
        let norm = normalize_owned_path(raw)?;
        if out
            .iter()
            .any(|existing: &String| paths_overlap(existing, &norm))
        {
            return Err(PoolError::InvalidRequest(format!(
                "ownedFiles contains duplicate or overlapping path `{norm}`"
            )));
        }
        out.push(norm);
    }
    Ok(out)
}

/// Return true if two normalized repository-relative paths are equal or parent/child.
pub fn paths_overlap(a: &str, b: &str) -> bool {
    let al = a.to_ascii_lowercase();
    let bl = b.to_ascii_lowercase();
    al == bl
        || al
            .strip_prefix(&bl)
            .is_some_and(|rest| rest.starts_with('/'))
        || bl
            .strip_prefix(&al)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn is_owned_match(candidate: &str, owned: &[String]) -> bool {
    if cfg!(windows) {
        owned.iter().any(|o| o.eq_ignore_ascii_case(candidate))
    } else {
        owned.iter().any(|o| o == candidate)
    }
}

/// Convert a canonical path to DOS/UNC syntax on Windows for Git and WSL `winPathToWsl`.
pub fn dos_git_path(path: &Path) -> Result<String, PoolError> {
    let raw = path
        .to_str()
        .ok_or_else(|| PoolError::Worktree("non UTF-8 path".into()))?;
    if !cfg!(windows) {
        return Ok(raw.to_string());
    }
    let clean = if let Some(tail) = raw.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{tail}")
    } else {
        raw.strip_prefix(r"\\?\").unwrap_or(raw).to_string()
    };
    Ok(clean)
}

fn tracked_numstat_paths(wt_root: &Path) -> Result<BTreeSet<String>, PoolError> {
    let raw = git_out(
        wt_root,
        "diff",
        &[
            "diff",
            "--numstat",
            "-z",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--ignore-submodules=none",
            "HEAD",
            "--",
        ],
    )?;
    let mut paths = BTreeSet::new();
    for rec in raw.split_terminator('\0') {
        let mut fields = rec.splitn(3, '\t');
        let (Some(added), Some(removed), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            return Err(PoolError::Worktree("unexpected git numstat entry".into()));
        };
        if (added, removed) != ("-", "-") {
            let a = added.parse::<u64>().unwrap_or(0);
            let d = removed.parse::<u64>().unwrap_or(0);
            if a == 0 && d == 0 {
                continue;
            }
        }
        if let Ok(norm) = normalize_owned_path(path) {
            paths.insert(norm);
        }
    }
    Ok(paths)
}

fn git_out(root: &Path, stage: &str, args: &[&str]) -> Result<String, PoolError> {
    let cwd = dos_git_path(root)?;
    let mut cmd = Command::new("git");
    for (key, _) in std::env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
        {
            cmd.env_remove(key);
        }
    }
    let out = cmd
        .current_dir(&cwd)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "submodule.recurse=false",
            "-c",
            "core.untrackedCache=false",
        ])
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| PoolError::Worktree(format!("git {stage} launch failed: {e}")))?;
    if !out.status.success() {
        return Err(PoolError::Worktree(format!(
            "git {stage} exited with {:?}",
            out.status.code()
        )));
    }
    String::from_utf8(out.stdout)
        .map_err(|_| PoolError::Worktree(format!("git {stage} returned non-UTF-8 output")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_path_validation_rejects_escape_and_overlaps() {
        assert_eq!(normalize_owned_path("./src\\lib.rs").unwrap(), "src/lib.rs");
        for bad in [
            "",
            "../x.rs",
            "a/../b.rs",
            "/abs/x.rs",
            "C:/x.rs",
            ".git/config",
            "src/.GiT/HEAD",
            "aux.txt",
            "foo.",
            "foo ",
        ] {
            assert!(
                normalize_owned_path(bad).is_err(),
                "expected error for {bad}"
            );
        }
        assert!(validate_owned_files(&[]).is_err());
        assert!(validate_owned_files(&["a".into(), "A/b.rs".into()]).is_err());
        assert!(validate_owned_files(&["src/lib.rs".into(), "src/main.rs".into()]).is_ok());
    }
}
