//! Worktree artifact hygiene, symlink/snapshot guards, `overlayUncommitted`
//! baseline snapshotting, CAS apply guards, and bounded diff preview helpers.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::worktree::{
    WORKTREE_OWNER_STAMP_FILE, WorktreeOwnerStamp, git_out, is_owned_match, normalize_owned_path,
};
use axon_pool_transport::PoolError;

pub(super) type TargetSnapshots = Vec<(PathBuf, Option<Vec<u8>>)>;

const KNOWN_CACHE_DIRS: &[&str] = &[
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".hypothesis",
];
const KNOWN_CACHE_EXTS: &[&str] = &[".pyc", ".pyo"];
const SOURCE_CONFIG_EXTS: &[&str] = &[
    ".rs", ".py", ".pyi", ".js", ".mjs", ".cjs", ".ts", ".tsx", ".jsx", ".go", ".java", ".kt",
    ".c", ".h", ".cc", ".cpp", ".hpp", ".toml", ".json", ".yaml", ".yml", ".md", ".sh", ".ps1",
    ".bat", ".cmd", ".lean", ".sql",
];
const SOURCE_EXACT_NAMES: &[&str] = &["cargo.lock", "makefile", "dockerfile"];
const MAX_DIFF_PREVIEW_BYTES: usize = 8192;

pub(super) fn snapshot_target_files(
    canon_workspace: &Path,
    affected: &[String],
) -> Result<TargetSnapshots, PoolError> {
    let mut snapshots: TargetSnapshots = Vec::with_capacity(affected.len());
    for rel in affected {
        ensure_no_symlink_components(canon_workspace, rel, "target")?;
        let target_path = canon_workspace.join(rel);
        match fs::symlink_metadata(&target_path) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) {
                    return Err(PoolError::Worktree(format!(
                        "target path `{rel}` is a symlink or reparse point"
                    )));
                }
                if !meta.is_file() {
                    return Err(PoolError::Worktree(format!(
                        "target path `{rel}` is not a regular file"
                    )));
                }
                let old_bytes = fs::read(&target_path)?;
                snapshots.push((target_path, Some(old_bytes)));
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                snapshots.push((target_path, None));
            }
            Err(err) => {
                return Err(PoolError::Worktree(format!(
                    "cannot inspect target file `{rel}`: {err}"
                )));
            }
        }
    }
    Ok(snapshots)
}

pub(super) fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

pub(super) fn ensure_no_symlink_components(
    root: &Path,
    rel: &str,
    label: &str,
) -> Result<(), PoolError> {
    let mut cur = root.to_path_buf();
    for seg in rel.split('/') {
        if seg.is_empty() {
            continue;
        }
        cur.push(seg);
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) {
                    return Err(PoolError::Worktree(format!(
                        "{label} path `{rel}` traverses a symlink or reparse point"
                    )));
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => break,
            Err(err) => {
                return Err(PoolError::Worktree(format!(
                    "cannot inspect {label} path `{rel}`: {err}"
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn tracked_numstat_paths(wt_root: &Path) -> Result<BTreeSet<String>, PoolError> {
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

fn is_source_test_or_config_path(norm: &str) -> bool {
    let lower = norm.to_ascii_lowercase();
    let base = lower.rsplit('/').next().unwrap_or(&lower);
    SOURCE_EXACT_NAMES.contains(&base) || SOURCE_CONFIG_EXTS.iter().any(|ext| base.ends_with(ext))
}

fn is_known_cache_artifact(norm: &str) -> bool {
    let lower = norm.to_ascii_lowercase();
    let base = lower.rsplit('/').next().unwrap_or(&lower);
    lower.split('/').any(|seg| KNOWN_CACHE_DIRS.contains(&seg))
        || KNOWN_CACHE_EXTS.iter().any(|ext| base.ends_with(ext))
}

pub(super) fn is_ignorable_build_artifact(
    wt_root: &Path,
    code: &str,
    norm: &str,
    normalized_owned: &[String],
) -> bool {
    if code != "??"
        || is_owned_match(norm, normalized_owned)
        || crate::file_budget::is_referee_protected_path(norm)
    {
        return false;
    }
    if is_known_cache_artifact(norm) {
        return true;
    }
    if is_source_test_or_config_path(norm) {
        return false;
    }
    axon_store::worktree_git::git_command(wt_root, &["check-ignore", "-q", "--", norm])
        .ok()
        .and_then(|mut cmd| cmd.status().ok())
        .is_some_and(|st| st.success())
}

pub(super) fn filter_and_clean_build_artifact(
    wt_root: &Path,
    code: &str,
    norm: &str,
    normalized_owned: &[String],
) -> bool {
    if !is_ignorable_build_artifact(wt_root, code, norm, normalized_owned) {
        return false;
    }
    if ensure_no_symlink_components(wt_root, norm, "artifact").is_ok() {
        let full = wt_root.join(norm);
        let _ = fs::remove_file(&full);
        let mut parent = full.parent();
        while let Some(dir) = parent {
            if dir == wt_root || !dir.starts_with(wt_root) || fs::remove_dir(dir).is_err() {
                break;
            }
            parent = dir.parent();
        }
    }
    true
}

pub(super) fn read_optional_owner_stamp(canon_wt: &Path) -> Option<WorktreeOwnerStamp> {
    let bytes = fs::read(canon_wt.parent()?.join(WORKTREE_OWNER_STAMP_FILE)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub(crate) fn overlay_owned_files_into_worktree(
    canonical_repo: &Path,
    wt_root: &Path,
    normalized_owned: &[String],
) -> Result<BTreeMap<String, Option<String>>, PoolError> {
    crate::file_budget::validate_referee_protection(normalized_owned)?;
    let mut hashes = BTreeMap::new();
    for rel in normalized_owned {
        ensure_no_symlink_components(canonical_repo, rel, "workspace")?;
        ensure_no_symlink_components(wt_root, rel, "worktree")?;
        let src = canonical_repo.join(rel);
        let dst = wt_root.join(rel);
        match fs::symlink_metadata(&src) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) || !meta.is_file() {
                    return Err(PoolError::Worktree(format!(
                        "overlayUncommitted source `{rel}` must be a regular non-symlink file"
                    )));
                }
                let bytes = fs::read(&src)?;
                hashes.insert(rel.clone(), Some(axon_core::sha256_hex(&bytes)));
                if let Some(parent) = dst.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(&dst, bytes)?;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                hashes.insert(rel.clone(), None);
                if let Ok(meta) = fs::symlink_metadata(&dst)
                    && meta.is_file()
                {
                    let _ = fs::remove_file(&dst);
                }
            }
            Err(err) => {
                return Err(PoolError::Worktree(format!(
                    "cannot inspect overlayUncommitted source `{rel}`: {err}"
                )));
            }
        }
    }
    let dirty = git_out(
        wt_root,
        "status",
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )?;
    if !dirty.is_empty() {
        let mut add_args: Vec<&str> = vec!["add", "-A", "-f", "--"];
        for rel in normalized_owned {
            add_args.push(rel.as_str());
        }
        git_out(wt_root, "overlay add", &add_args)?;
        git_out(
            wt_root,
            "overlay commit",
            &[
                "-c",
                "user.name=axon-overlay",
                "-c",
                "user.email=axon-overlay@local.invalid",
                "commit",
                "--no-verify",
                "-q",
                "-m",
                "axon: overlay uncommitted baseline",
            ],
        )?;
    }
    Ok(hashes)
}

pub(super) fn verify_overlay_target_cas(
    canon_workspace: &Path,
    affected: &[String],
    expected_hashes: &BTreeMap<String, Option<String>>,
) -> Result<(), PoolError> {
    for rel in affected {
        let Some(expected) = expected_hashes.get(rel) else {
            return Err(PoolError::Worktree(format!(
                "missing overlayUncommitted snapshot hash for `{rel}`"
            )));
        };
        ensure_no_symlink_components(canon_workspace, rel, "target")?;
        let target_path = canon_workspace.join(rel);
        let current = match fs::symlink_metadata(&target_path) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) || !meta.is_file() {
                    return Err(PoolError::Worktree(format!(
                        "target path `{rel}` is not a regular non-symlink file"
                    )));
                }
                Some(axon_core::sha256_hex(&fs::read(&target_path)?))
            }
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => {
                return Err(PoolError::Worktree(format!(
                    "cannot inspect target file `{rel}`: {err}"
                )));
            }
        };
        if &current != expected {
            return Err(PoolError::Worktree(format!(
                "target workspace file `{rel}` changed after overlayUncommitted snapshot"
            )));
        }
    }
    Ok(())
}

pub(super) fn check_target_apply_guard(
    canon_workspace: &Path,
    canon_wt: &Path,
    affected: &[String],
) -> Result<(), PoolError> {
    if let Some(stamp) = read_optional_owner_stamp(canon_wt)
        && stamp.overlay_uncommitted
    {
        return verify_overlay_target_cas(canon_workspace, affected, &stamp.overlay_source_hashes);
    }
    let mut status_args: Vec<&str> = vec![
        "status",
        "--porcelain=v1",
        "-z",
        "--no-renames",
        "--untracked-files=all",
        "--",
    ];
    for p in affected {
        status_args.push(p.as_str());
    }
    let target_dirty = git_out(canon_workspace, "target status", &status_args)?;
    if !target_dirty.is_empty() {
        return Err(PoolError::Worktree(
            "target workspace has uncommitted changes in ownedFiles".into(),
        ));
    }
    Ok(())
}

pub(super) fn build_bounded_diff_preview(
    wt_root: &Path,
    changed_files: &[String],
    untracked_files: &[String],
) -> Option<String> {
    let mut out = String::new();
    if !changed_files.is_empty() {
        let mut args: Vec<&str> = vec!["diff", "--no-ext-diff", "--no-textconv", "HEAD", "--"];
        for p in changed_files {
            args.push(p.as_str());
        }
        if let Ok(diff) = git_out(wt_root, "diff preview", &args) {
            out.push_str(&diff);
        }
    }
    if !untracked_files.is_empty() {
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str("--- untracked ---\n");
        for p in untracked_files {
            out.push_str(p);
            out.push('\n');
        }
    }
    if out.trim().is_empty() {
        return None;
    }
    if out.len() > MAX_DIFF_PREVIEW_BYTES {
        let mut cut = MAX_DIFF_PREVIEW_BYTES;
        while cut > 0 && !out.is_char_boundary(cut) {
            cut -= 1;
        }
        out.truncate(cut);
        out.push_str("\n...[truncated]...");
    }
    Some(out)
}

/// Sweep expired failed worktrees and enforce the P0-05 default LRU caps (20 trees / 2 GiB).
pub fn sweep_dirty_failed_worktrees(
    worktree_base_dir: &Path,
    now_ms: u64,
) -> crate::worktree_artifact_manifest::DirtyRetentionSweepReport {
    crate::worktree_artifact_manifest::sweep_dirty_failed_worktrees_lru(
        worktree_base_dir,
        now_ms,
        crate::worktree_artifact_manifest::DIRTY_FAILED_MAX_TREES,
        crate::worktree_artifact_manifest::DIRTY_FAILED_MAX_BYTES,
    )
}
