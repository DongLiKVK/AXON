//! Private Git staging ref topology (`refs/axon/staging/<id>`) for v4.1 Phase 2.
//!
//! Accumulates wave commits in isolated detached worktrees and updates private refs without
//! ever touching the user's main working tree or index.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use axon_core::path::{normalize_owned_path, validate_owned_files};
use axon_store::StoreError;
use axon_store::worktree_git::{dos_git_path, git_bytes, git_command, git_text};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use axon_pool_transport::PoolError;

pub const STAGING_REF_PREFIX: &str = "refs/axon/staging/";
pub const ARCHIVE_REF_PREFIX: &str = "refs/axon/archive/";
pub const MISSION_BRANCH_PREFIX: &str = "axon/mission-";
pub const UNDO_BRANCH_PREFIX: &str = "axon/undo-";
pub const MAX_DIFF_SUMMARY_BYTES: usize = 16 * 1024;

/// Receipt produced after committing one worker wave onto a private staging ref.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaveStagingCommit {
    pub staging_ref: String,
    pub commit_sha: String,
    pub parent_sha: String,
    pub changed_files: Vec<String>,
    pub diff_summary: String,
}

/// RAII handle for a temporary detached Git worktree cleaned up on drop.
#[derive(Debug)]
pub(crate) struct TempDetachedWorktree {
    repo_root: PathBuf,
    parent_dir: PathBuf,
    worktree_path: PathBuf,
}

impl TempDetachedWorktree {
    pub(crate) fn path(&self) -> &Path {
        &self.worktree_path
    }
}

impl Drop for TempDetachedWorktree {
    fn drop(&mut self) {
        if let Ok(dos_wt) = dos_git_path(&self.worktree_path) {
            let _ = git_bytes(&self.repo_root, &["worktree", "remove", "--force", &dos_wt]);
        }
        let _ = fs::remove_dir_all(&self.parent_dir);
    }
}

fn wt_err(msg: impl Into<String>) -> PoolError {
    PoolError::Worktree(msg.into())
}

fn git_err(err: StoreError) -> PoolError {
    PoolError::Worktree(err.to_string())
}

fn validate_commit_sha(raw: &str, label: &str) -> Result<String, PoolError> {
    let s = raw.trim();
    if !matches!(s.len(), 40 | 64) || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(PoolError::InvalidRequest(format!(
            "invalid {label}: expected 40 or 64 hex commit SHA"
        )));
    }
    Ok(s.to_string())
}

fn validate_rev_arg(rev: &str, label: &str) -> Result<(), PoolError> {
    if rev.is_empty() || rev.starts_with('-') || rev.bytes().any(|b| b.is_ascii_control()) {
        return Err(PoolError::InvalidRequest(format!("invalid {label}")));
    }
    Ok(())
}

/// Validate one ref/branch segment: ASCII alphanumeric, `-`, `_`, 1..=64 chars, no leading `-` or `..`.
pub fn sanitize_ref_segment(raw: &str) -> Result<String, PoolError> {
    let ok = !raw.is_empty()
        && raw.len() <= 64
        && !raw.starts_with('-')
        && !raw.contains("..")
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        return Err(PoolError::InvalidRequest(format!(
            "invalid ref segment `{raw}`"
        )));
    }
    Ok(raw.to_string())
}

pub fn staging_ref_name(mission_id: &str) -> Result<String, PoolError> {
    Ok(format!(
        "{STAGING_REF_PREFIX}{}",
        sanitize_ref_segment(mission_id)?
    ))
}

pub fn archive_ref_name(mission_id: &str, ts_ms: u64) -> Result<String, PoolError> {
    Ok(format!(
        "{ARCHIVE_REF_PREFIX}{}-{ts_ms}",
        sanitize_ref_segment(mission_id)?
    ))
}

pub fn mission_branch_name(mission_id: &str) -> Result<String, PoolError> {
    Ok(format!(
        "{MISSION_BRANCH_PREFIX}{}",
        sanitize_ref_segment(mission_id)?
    ))
}

pub fn undo_branch_name(mission_id: &str) -> Result<String, PoolError> {
    Ok(format!(
        "{UNDO_BRANCH_PREFIX}{}",
        sanitize_ref_segment(mission_id)?
    ))
}

pub(crate) fn floor_char_boundary(s: &str, max_bytes: usize) -> usize {
    if max_bytes >= s.len() {
        return s.len();
    }
    let mut idx = max_bytes;
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

/// Check whether `full_ref` exists via `git show-ref --verify --hash`.
pub fn ref_exists(repo_root: &Path, full_ref: &str) -> Result<Option<String>, PoolError> {
    validate_rev_arg(full_ref, "full_ref")?;
    let mut cmd =
        git_command(repo_root, &["show-ref", "--verify", "--hash", full_ref]).map_err(wt_err)?;
    let out = cmd.output()?;
    if !out.status.success() {
        return Ok(None);
    }
    let sha = String::from_utf8(out.stdout)
        .map_err(|_| wt_err("git show-ref returned non-UTF-8 output"))?
        .trim()
        .to_string();
    Ok((!sha.is_empty()).then_some(sha))
}

/// Point `full_ref` at `commit_sha` via `git update-ref`.
pub fn update_ref(repo_root: &Path, full_ref: &str, commit_sha: &str) -> Result<(), PoolError> {
    validate_rev_arg(full_ref, "full_ref")?;
    let sha = validate_commit_sha(commit_sha, "commit_sha")?;
    git_bytes(repo_root, &["update-ref", full_ref, &sha]).map_err(git_err)?;
    Ok(())
}

/// Delete `full_ref` via `git update-ref -d`.
pub fn delete_ref(repo_root: &Path, full_ref: &str) -> Result<(), PoolError> {
    validate_rev_arg(full_ref, "full_ref")?;
    git_bytes(repo_root, &["update-ref", "-d", full_ref]).map_err(git_err)?;
    Ok(())
}

/// Initialize `refs/axon/staging/<mission_id>` to `base_head` without touching working tree/index.
pub fn init_staging_ref(
    repo_root: &Path,
    mission_id: &str,
    base_head: &str,
) -> Result<String, PoolError> {
    let sha = validate_commit_sha(base_head, "base_head")?;
    let full_ref = staging_ref_name(mission_id)?;
    update_ref(repo_root, &full_ref, &sha)?;
    Ok(full_ref)
}

/// Create a temporary detached worktree checked out at `rev` with RAII cleanup on drop.
pub(crate) fn create_temp_detached_worktree(
    repo_root: &Path,
    worktree_base_dir: &Path,
    prefix: &str,
    rev: &str,
) -> Result<TempDetachedWorktree, PoolError> {
    let safe_prefix = sanitize_ref_segment(prefix)?;
    validate_rev_arg(rev, "rev")?;
    let repo_root = repo_root
        .canonicalize()
        .map_err(|_| wt_err("cannot resolve repository root"))?;
    fs::create_dir_all(worktree_base_dir)?;
    let base = worktree_base_dir
        .canonicalize()
        .map_err(|_| wt_err("cannot resolve worktree base dir"))?;
    let parent_dir = base.join(format!("{safe_prefix}_{}", Uuid::new_v4().simple()));
    let worktree_path = parent_dir.join("repo");
    fs::create_dir(&parent_dir)?;

    let dos_wt = dos_git_path(&worktree_path).map_err(wt_err)?;
    let args = ["worktree", "add", "--detach", "--quiet", &dos_wt, rev];
    if let Err(err) = git_bytes(&repo_root, &args).map_err(git_err) {
        let _ = fs::remove_dir_all(&parent_dir);
        return Err(err);
    }
    Ok(TempDetachedWorktree {
        repo_root,
        parent_dir,
        worktree_path,
    })
}

/// Commit owned changes from `worker_worktree` onto `refs/axon/staging/<mission_id>`.
pub fn commit_wave_to_staging(
    repo_root: &Path,
    worktree_base_dir: &Path,
    mission_id: &str,
    worker_worktree: &Path,
    owned_files: &[String],
    commit_message: &str,
) -> Result<WaveStagingCommit, PoolError> {
    let normalized_owned = validate_owned_files(owned_files).map_err(PoolError::InvalidRequest)?;
    let staging_ref = staging_ref_name(mission_id)?;
    let parent_sha = ref_exists(repo_root, &staging_ref)?
        .ok_or_else(|| wt_err(format!("staging ref `{staging_ref}` does not exist")))?;
    let canon_worker = worker_worktree
        .canonicalize()
        .map_err(|_| wt_err("cannot resolve worker worktree"))?;

    let temp_wt = create_temp_detached_worktree(repo_root, worktree_base_dir, "stg", &parent_sha)?;
    let touched = sync_owned_changes(repo_root, &canon_worker, temp_wt.path(), &normalized_owned)?;
    if touched.is_empty() {
        return Err(wt_err("wave produced no staged changes"));
    }

    let mut add_args: Vec<&str> = Vec::with_capacity(touched.len() + 3);
    add_args.extend(["add", "-A", "--"]);
    add_args.extend(touched.iter().map(String::as_str));
    git_bytes(temp_wt.path(), &add_args).map_err(git_err)?;

    let raw_changed =
        git_bytes(temp_wt.path(), &["diff", "--cached", "--name-only", "-z"]).map_err(git_err)?;
    let mut changed_files = parse_nul_paths(&raw_changed)?;
    changed_files.sort();
    changed_files.dedup();
    if changed_files.is_empty() {
        return Err(wt_err("wave produced no staged changes"));
    }

    let diff_summary = diff_pair(temp_wt.path(), &["--cached"], MAX_DIFF_SUMMARY_BYTES)?;
    let commit_args = [
        "-c",
        "user.name=axon-daemon",
        "-c",
        "user.email=axon-daemon@local.invalid",
        "commit",
        "-m",
        commit_message,
        "--no-verify",
    ];
    git_bytes(temp_wt.path(), &commit_args).map_err(git_err)?;
    let commit_sha =
        git_text(temp_wt.path(), &["rev-parse", "--verify", "HEAD^{commit}"]).map_err(git_err)?;
    update_ref(repo_root, &staging_ref, &commit_sha)?;
    drop(temp_wt);

    Ok(WaveStagingCommit {
        staging_ref,
        commit_sha,
        parent_sha,
        changed_files,
        diff_summary,
    })
}

/// Archive an existing staging ref to `refs/axon/archive/<mission_id>-<ts_ms>` and delete it.
pub fn archive_staging_ref(
    repo_root: &Path,
    mission_id: &str,
    ts_ms: u64,
) -> Result<Option<String>, PoolError> {
    let staging_ref = staging_ref_name(mission_id)?;
    let Some(sha) = ref_exists(repo_root, &staging_ref)? else {
        return Ok(None);
    };
    let archive_ref = archive_ref_name(mission_id, ts_ms)?;
    update_ref(repo_root, &archive_ref, &sha)?;
    delete_ref(repo_root, &staging_ref)?;
    Ok(Some(archive_ref))
}

/// Archive any existing staging ref and reset `refs/axon/staging/<mission_id>` to `new_base_head`.
pub fn archive_and_reset_staging(
    repo_root: &Path,
    mission_id: &str,
    ts_ms: u64,
    new_base_head: &str,
) -> Result<(Option<String>, String), PoolError> {
    let valid_head = validate_commit_sha(new_base_head, "new_base_head")?;
    let archived = archive_staging_ref(repo_root, mission_id, ts_ms)?;
    let staging_ref = init_staging_ref(repo_root, mission_id, &valid_head)?;
    Ok((archived, staging_ref))
}

/// Extract a bounded `--stat` + `-U3` diff summary between `base_rev` and `target_rev`.
pub fn extract_diff_summary(
    repo_root: &Path,
    base_rev: &str,
    target_rev: &str,
    max_bytes: usize,
) -> Result<String, PoolError> {
    validate_rev_arg(base_rev, "base_rev")?;
    validate_rev_arg(target_rev, "target_rev")?;
    diff_pair(repo_root, &[base_rev, target_rev, "--"], max_bytes)
}

fn diff_pair(dir: &Path, extra: &[&str], max_bytes: usize) -> Result<String, PoolError> {
    let mut stat_a = vec!["diff", "--stat", "--no-ext-diff", "--no-textconv"];
    stat_a.extend_from_slice(extra);
    let mut patch_a = vec!["diff", "-U3", "--no-ext-diff", "--no-textconv"];
    patch_a.extend_from_slice(extra);
    let stat = git_bytes(dir, &stat_a).map_err(git_err)?;
    let patch = git_bytes(dir, &patch_a).map_err(git_err)?;
    Ok(format_bounded_diff(&stat, &patch, max_bytes))
}

fn sync_owned_changes(
    repo_root: &Path,
    canon_worker: &Path,
    staging_wt: &Path,
    normalized_owned: &[String],
) -> Result<Vec<String>, PoolError> {
    let args = [
        "status",
        "--porcelain=v1",
        "-z",
        "--no-renames",
        "--untracked-files=all",
    ];
    let raw_status = git_bytes(canon_worker, &args).map_err(git_err)?;
    let mut seen = BTreeSet::new();
    let mut writes: Vec<(String, Vec<u8>)> = Vec::new();
    let mut deletes: Vec<String> = Vec::new();
    for entry in raw_status.split(|&b| b == 0).filter(|e| !e.is_empty()) {
        if entry.len() < 4 || entry[2] != b' ' {
            return Err(wt_err("unexpected git status entry"));
        }
        let raw_path =
            std::str::from_utf8(&entry[3..]).map_err(|_| wt_err("non-UTF-8 path in git status"))?;
        let norm = normalize_owned_path(raw_path).map_err(PoolError::InvalidRequest)?;
        if !matches_owned_scope(&norm, normalized_owned) || !seen.insert(norm.clone()) {
            continue;
        }
        collect_one_owned_change(
            canon_worker,
            staging_wt,
            &norm,
            &entry[..2],
            &mut writes,
            &mut deletes,
        )?;
    }
    if writes.is_empty() && deletes.is_empty() {
        return Err(wt_err("wave produced no staged changes"));
    }
    crate::file_budget::validate_candidate_writes(repo_root, &writes)?;
    if crate::file_budget::is_controlled_evolution_mode() && !deletes.is_empty() {
        crate::file_budget::validate_referee_protection(&deletes)?;
    }

    let mut touched = Vec::with_capacity(writes.len() + deletes.len());
    for (rel, bytes) in writes {
        ensure_no_symlink_components(staging_wt, &rel, "staging")?;
        let dst = staging_wt.join(&rel);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&dst, bytes)?;
        touched.push(rel);
    }
    for rel in deletes {
        ensure_no_symlink_components(staging_wt, &rel, "staging")?;
        let dst = staging_wt.join(&rel);
        match fs::remove_file(&dst) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        touched.push(rel);
    }
    touched.sort();
    Ok(touched)
}

fn collect_one_owned_change(
    canon_worker: &Path,
    staging_wt: &Path,
    rel: &str,
    status_code: &[u8],
    writes: &mut Vec<(String, Vec<u8>)>,
    deletes: &mut Vec<String>,
) -> Result<(), PoolError> {
    ensure_no_symlink_components(canon_worker, rel, "worker")?;
    ensure_no_symlink_components(staging_wt, rel, "staging")?;
    let src = canon_worker.join(rel);
    match fs::symlink_metadata(&src) {
        Ok(meta) => {
            if is_symlink_or_reparse(&meta) {
                return Err(wt_err(format!(
                    "worker path `{rel}` is a symlink or reparse point"
                )));
            }
            if !meta.is_file() {
                return Err(wt_err(format!("worker path `{rel}` is not a regular file")));
            }
            writes.push((rel.to_string(), fs::read(&src)?));
        }
        Err(err)
            if err.kind() == std::io::ErrorKind::NotFound
                && (status_code[0] == b'D' || status_code[1] == b'D') =>
        {
            deletes.push(rel.to_string());
        }
        Err(err) => return Err(wt_err(format!("cannot inspect worker file `{rel}`: {err}"))),
    }
    Ok(())
}

fn matches_owned_scope(candidate: &str, owned: &[String]) -> bool {
    owned.iter().any(|o| {
        if cfg!(windows) {
            candidate.eq_ignore_ascii_case(o)
                || (candidate.len() > o.len()
                    && candidate.as_bytes()[o.len()] == b'/'
                    && candidate[..o.len()].eq_ignore_ascii_case(o))
        } else {
            candidate == o
                || candidate
                    .strip_prefix(o.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        }
    })
}

fn parse_nul_paths(raw: &[u8]) -> Result<Vec<String>, PoolError> {
    let mut paths = Vec::new();
    for entry in raw.split(|&b| b == 0).filter(|e| !e.is_empty()) {
        let s = std::str::from_utf8(entry).map_err(|_| wt_err("non-UTF-8 path in git diff"))?;
        paths.push(s.replace('\\', "/"));
    }
    Ok(paths)
}

fn format_bounded_diff(stat_bytes: &[u8], patch_bytes: &[u8], max_bytes: usize) -> String {
    let stat = String::from_utf8_lossy(stat_bytes);
    let patch = String::from_utf8_lossy(patch_bytes);
    let (stat_t, patch_t) = (stat.trim_end(), patch.trim_end());
    let combined = match (stat_t.is_empty(), patch_t.is_empty()) {
        (true, true) => String::new(),
        (false, true) => stat_t.to_string(),
        (true, false) => patch_t.to_string(),
        (false, false) => format!("{stat_t}\n\n{patch_t}"),
    };
    combined[..floor_char_boundary(&combined, max_bytes)].to_string()
}

#[doc(hidden)]
pub fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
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

fn ensure_no_symlink_components(root: &Path, rel: &str, label: &str) -> Result<(), PoolError> {
    let mut cur = root.to_path_buf();
    for seg in rel.split('/').filter(|s| !s.is_empty()) {
        cur.push(seg);
        match fs::symlink_metadata(&cur) {
            Ok(meta) if is_symlink_or_reparse(&meta) => {
                return Err(wt_err(format!(
                    "{label} path `{rel}` traverses a symlink or reparse point"
                )));
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
            Err(err) => {
                return Err(wt_err(format!(
                    "cannot inspect {label} path `{rel}`: {err}"
                )));
            }
        }
    }
    Ok(())
}
