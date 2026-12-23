//! Shared sanitized Git worktree & dirty-tree helpers reused by `axon-pool` and `axon-swarm`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use axon_core::path::paths_overlap;

use crate::error::StoreError;

/// Convert a canonical path to DOS/UNC syntax on Windows for Git and external tools.
pub fn dos_git_path(path: &Path) -> Result<String, String> {
    let raw = path.to_str().ok_or_else(|| "non UTF-8 path".to_string())?;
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

/// Normalize a filesystem path for cross-platform identity comparisons (strips Windows `\\?\`).
pub fn normalize_fs_path(path: &Path) -> String {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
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

/// Build a sanitized `git` command with ambient `GIT_*` vars removed and hooks/fsmonitor disabled.
pub fn git_command(root: &Path, args: &[&str]) -> Result<Command, String> {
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
    cmd.current_dir(&cwd)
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
        .stdin(Stdio::null());
    Ok(cmd)
}

/// Execute a sanitized `git` command and return raw stdout bytes.
pub fn git_bytes(repo_dir: &Path, args: &[&str]) -> Result<Vec<u8>, StoreError> {
    let mut cmd = git_command(repo_dir, args).map_err(StoreError::Serialization)?;
    let out = cmd.output()?;
    if !out.status.success() {
        return Err(StoreError::Serialization(format!(
            "git {} exited with {:?}: {}",
            args.join(" "),
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(out.stdout)
}

/// Execute a sanitized `git` command and return UTF-8 stdout (trimmed).
pub fn git_text(repo_dir: &Path, args: &[&str]) -> Result<String, StoreError> {
    let raw = git_bytes(repo_dir, args)?;
    let text = String::from_utf8(raw).map_err(|_| {
        StoreError::Serialization(format!("git {} returned non-UTF-8 output", args.join(" ")))
    })?;
    Ok(text.trim().to_string())
}

/// Resolve the repository's `.git` (or linked worktree git-dir) path.
pub fn git_dir_path(repo_dir: &Path) -> Result<PathBuf, StoreError> {
    let raw = git_text(repo_dir, &["rev-parse", "--git-dir"])?;
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        Ok(p)
    } else {
        Ok(repo_dir.join(p))
    }
}

/// Return a label describing any in-progress Git operation or unmerged index state.
pub fn has_in_progress_git_op(repo_dir: &Path) -> Result<Option<&'static str>, StoreError> {
    let git_dir = git_dir_path(repo_dir)?;
    for (marker, label) in [
        ("MERGE_HEAD", "merge"),
        ("REBASE_HEAD", "rebase"),
        ("rebase-merge", "rebase"),
        ("rebase-apply", "rebase"),
        ("CHERRY_PICK_HEAD", "cherry-pick"),
        ("REVERT_HEAD", "revert"),
        ("BISECT_LOG", "bisect"),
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

/// Capture currently dirty tracked, untracked, or ignored paths from
/// `git status --porcelain=v1 -z -uall --ignored=matching`.
pub fn capture_tracked_dirty_files(repo_dir: &Path) -> Result<BTreeSet<String>, StoreError> {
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

/// Return any dirty paths in `repo_dir` overlapping `owned_files`.
pub fn check_no_dirty_overlap(
    repo_dir: &Path,
    owned_files: &[String],
) -> Result<Vec<String>, StoreError> {
    let dirty = capture_tracked_dirty_files(repo_dir)?;
    Ok(dirty
        .into_iter()
        .filter(|p| owned_files.iter().any(|o| paths_overlap(p, o)))
        .collect())
}
