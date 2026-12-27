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
    let clean = if let Some(rest) = raw
        .strip_prefix(r"\\?\")
        .or_else(|| raw.strip_prefix("//?/"))
    {
        if rest.len() >= 4
            && rest.as_bytes()[..3].eq_ignore_ascii_case(b"UNC")
            && matches!(rest.as_bytes()[3], b'\\' | b'/')
        {
            format!(r"\\{}", &rest[4..])
        } else {
            rest.to_string()
        }
    } else {
        raw.to_string()
    };
    Ok(clean)
}

fn is_windows_drive_prefix(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':' && (b.len() == 2 || b[2] == b'/')
}

fn is_windows_abs_path(s: &str) -> bool {
    is_windows_drive_prefix(s) || s.starts_with("//")
}

fn strip_extended_prefix_slashes(raw: &str) -> String {
    let s = raw.replace('\\', "/");
    if let Some(rest) = s.strip_prefix("//?/") {
        if rest.len() >= 4
            && rest.as_bytes()[..3].eq_ignore_ascii_case(b"UNC")
            && rest.as_bytes()[3] == b'/'
        {
            return format!("//{}", &rest[4..]);
        }
        return rest.to_string();
    }
    if let Some(rest) = s.strip_prefix("//./") {
        if rest.len() >= 4
            && rest.as_bytes()[..3].eq_ignore_ascii_case(b"UNC")
            && rest.as_bytes()[3] == b'/'
        {
            return format!("//{}", &rest[4..]);
        }
        if is_windows_drive_prefix(rest) {
            return rest.to_string();
        }
    }
    s
}

fn collapse_slashes(s: &str) -> String {
    let (prefix, rest) = if let Some(tail) = s.strip_prefix("//") {
        ("//", tail)
    } else if let Some(tail) = s.strip_prefix('/') {
        ("/", tail)
    } else {
        ("", s)
    };
    let mut out = String::with_capacity(s.len());
    out.push_str(prefix);
    let mut prev_slash = !prefix.is_empty();
    for ch in rest.chars() {
        if ch == '/' {
            if !prev_slash && !(out.is_empty() && prefix.is_empty()) {
                out.push('/');
            }
            prev_slash = true;
        } else {
            out.push(ch);
            prev_slash = false;
        }
    }
    if out.len() > 1 {
        let trimmed_len = out.trim_end_matches('/').len();
        if trimmed_len > 0 {
            out.truncate(trimmed_len);
        } else if prefix == "/" {
            out.truncate(1);
        }
    }
    out
}

fn normalize_windows_drive_letter(s: &str) -> String {
    let b = s.as_bytes();
    if b.len() >= 2 && b[0].is_ascii_uppercase() && b[1] == b':' && (b.len() == 2 || b[2] == b'/') {
        let mut out = String::with_capacity(s.len());
        out.push((b[0] as char).to_ascii_lowercase());
        out.push_str(&s[1..]);
        out
    } else {
        s.to_string()
    }
}

fn normalize_path_lexical(raw: &str) -> String {
    let stripped = strip_extended_prefix_slashes(raw);
    let collapsed = collapse_slashes(&stripped);
    if cfg!(windows) {
        collapsed.to_ascii_lowercase()
    } else {
        normalize_windows_drive_letter(&collapsed)
    }
}

/// Normalize a filesystem path for cross-platform identity comparisons (strips Windows `\\?\`).
pub fn normalize_fs_path(path: &Path) -> String {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    normalize_path_lexical(&resolved.to_string_lossy())
}

/// Windows process creation flag that suppresses visible console windows for child processes.
#[cfg(windows)]
pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Configure a [`Command`] so Windows never flashes a visible console window when spawning it.
pub fn hide_console_window(cmd: &mut Command) -> &mut Command {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd
}

/// Build a sanitized `git` command with ambient `GIT_*` vars removed and hooks/fsmonitor disabled.
pub fn git_command(root: &Path, args: &[&str]) -> Result<Command, String> {
    let cwd = dos_git_path(root)?;
    let mut cmd = Command::new("git");
    hide_console_window(&mut cmd);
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

fn strip_repo_prefix<'a>(
    cand: &'a str,
    repo_root_norm: &str,
    case_insensitive: bool,
) -> Option<&'a str> {
    if repo_root_norm.is_empty() {
        return None;
    }
    if repo_root_norm == "/" {
        return cand.strip_prefix('/');
    }
    let root_bytes = repo_root_norm.as_bytes();
    let cand_bytes = cand.as_bytes();
    if cand_bytes.len() <= root_bytes.len() || cand_bytes[root_bytes.len()] != b'/' {
        return None;
    }
    let prefix_matches = if case_insensitive {
        cand_bytes[..root_bytes.len()].eq_ignore_ascii_case(root_bytes)
    } else {
        &cand_bytes[..root_bytes.len()] == root_bytes
    };
    if prefix_matches {
        Some(&cand[root_bytes.len() + 1..])
    } else {
        None
    }
}

fn normalize_dirty_overlap_path(repo_root_norm: &str, raw: &str) -> String {
    let lexical = normalize_path_lexical(raw);
    let case_insensitive =
        cfg!(windows) || is_windows_abs_path(repo_root_norm) || is_windows_abs_path(&lexical);
    let stripped = if let Some(rel) = strip_repo_prefix(&lexical, repo_root_norm, case_insensitive)
    {
        rel.to_string()
    } else if lexical.starts_with('/') || is_windows_abs_path(&lexical) {
        let canon = normalize_fs_path(Path::new(raw));
        strip_repo_prefix(&canon, repo_root_norm, case_insensitive)
            .map(str::to_string)
            .unwrap_or(lexical)
    } else {
        lexical
    };

    let mut rel = stripped.as_str();
    while let Some(rest) = rel.strip_prefix("./") {
        rel = rest;
    }
    rel.to_string()
}

fn find_dirty_overlaps(
    repo_dir: &Path,
    dirty: BTreeSet<String>,
    owned_files: &[String],
) -> Vec<String> {
    let repo_root_norm = normalize_fs_path(repo_dir);
    let normalized_owned: Vec<String> = owned_files
        .iter()
        .map(|o| normalize_dirty_overlap_path(&repo_root_norm, o))
        .collect();
    dirty
        .into_iter()
        .filter(|p| {
            let norm_p = normalize_dirty_overlap_path(&repo_root_norm, p);
            normalized_owned.iter().any(|o| paths_overlap(&norm_p, o))
        })
        .collect()
}

/// Return any dirty paths in `repo_dir` overlapping `owned_files`.
pub fn check_no_dirty_overlap(
    repo_dir: &Path,
    owned_files: &[String],
) -> Result<Vec<String>, StoreError> {
    let dirty = capture_tracked_dirty_files(repo_dir)?;
    Ok(find_dirty_overlaps(repo_dir, dirty, owned_files))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_fs_path_windows_edge_drive_case_and_extended_prefixes() {
        let a = normalize_fs_path(Path::new(r"\\?\C:\Work\Repo\"));
        let b = normalize_fs_path(Path::new(r"c:/Work/Repo"));
        let c = normalize_fs_path(Path::new(r"\\.\C:\Work\\Repo///"));
        assert_eq!(a, b);
        assert_eq!(b, c);
        assert!(a.starts_with("c:/"), "expected lowercase drive letter: {a}");

        let unc_upper = normalize_fs_path(Path::new(r"\\?\UNC\Server\Share\Repo\"));
        let unc_mixed = normalize_fs_path(Path::new(r"\\?\Unc\Server\Share\Repo"));
        let unc_plain = normalize_fs_path(Path::new(r"\\Server\Share\Repo"));
        assert_eq!(unc_upper, unc_mixed);
        assert_eq!(unc_mixed, unc_plain);
        assert!(
            unc_mixed.starts_with("//"),
            "expected UNC prefix preserved: {unc_mixed}"
        );
    }

    #[test]
    fn dirty_overlap_matches_windows_extended_prefix_drive_case_and_dot_slash() {
        let repo = Path::new(r"\\?\C:\Work\Repo");
        let dirty: BTreeSet<String> = [
            "src/lib.rs".to_string(),
            "crates/a/mod.rs".to_string(),
            "README.md".to_string(),
        ]
        .into_iter()
        .collect();

        let owned = vec![
            r"c:\work\repo\src\lib.rs".to_string(),
            r"\\?\C:\Work\Repo\crates\a".to_string(),
            r".\README.md".to_string(),
            r"\\?\C:\Work\Repo2\src\lib.rs".to_string(),
        ];

        let overlaps = find_dirty_overlaps(repo, dirty, &owned);
        assert_eq!(
            overlaps,
            vec![
                "README.md".to_string(),
                "crates/a/mod.rs".to_string(),
                "src/lib.rs".to_string(),
            ]
        );
    }

    #[test]
    fn dirty_overlap_does_not_match_sibling_repo_with_shared_prefix() {
        let repo = Path::new(r"C:\Work\Repo");
        let dirty: BTreeSet<String> = ["src/lib.rs".to_string()].into_iter().collect();
        let owned = vec![r"\\?\c:\work\repo-other\src\lib.rs".to_string()];
        let overlaps = find_dirty_overlaps(repo, dirty, &owned);
        assert!(overlaps.is_empty(), "unexpected overlap: {overlaps:?}");
    }

    #[test]
    fn hide_console_window_configures_git_command_without_error() {
        #[cfg(windows)]
        assert_eq!(CREATE_NO_WINDOW, 0x0800_0000);
        let mut cmd = git_command(Path::new("."), &["--version"]).expect("build git command");
        let out = hide_console_window(&mut cmd)
            .output()
            .expect("run git --version");
        assert!(
            out.status.success(),
            "git --version failed: {:?}",
            out.status
        );
    }
}
