//! Dirty failed-worktree artifact manifest and bounded LRU retention policy (P0-05).
//!
//! Guarantees:
//! - Clean/empty failed worktrees (`dirty == false`) are NEVER retained (released immediately).
//! - Dirty failed worktrees with `retain_dirty_timeout_artifacts == true` persist
//!   `axon-artifact-manifest.json` in the wrapper directory and are retained for 24h.
//! - When `retain_dirty_timeout_artifacts == false`, dirty failed worktrees fall back to the
//!   legacy 30m TTL (`DEFAULT_FAILED_WORKTREE_TTL_MS`).
//! - Dual-dimension LRU eviction caps retained dirty failed trees at 20 trees / 2 GiB total,
//!   never touching `retained_completed` or active worktrees.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use axon_pool_transport::PoolError;
use serde::{Deserialize, Serialize};

use crate::retry_support::DEFAULT_FAILED_WORKTREE_TTL_MS;
use crate::worktree::{WORKTREE_OWNER_STAMP_FILE, WorktreeOwnerStamp, dos_git_path};

/// Filename persisted in the worktree wrapper directory next to the owner stamp.
pub const ARTIFACT_MANIFEST_FILE: &str = "axon-artifact-manifest.json";
/// 24-hour retention TTL for dirty failed/timed-out worktrees when enabled.
pub const DIRTY_FAILED_RETENTION_TTL_MS: u64 = 24 * 60 * 60 * 1000;
/// Maximum number of retained dirty failed worktrees before LRU eviction triggers.
pub const DIRTY_FAILED_MAX_TREES: usize = 20;
/// Maximum aggregate byte size (2 GiB) of retained dirty failed worktrees before LRU eviction.
pub const DIRTY_FAILED_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Maximum file size scanned for line counts when summarizing untracked files.
const MAX_LINE_COUNT_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// Per-file summary entry recorded inside [`ArtifactManifest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactFileStat {
    pub path: String,
    pub added_lines: u64,
    pub deleted_lines: u64,
    pub size_bytes: u64,
}

/// Persisted manifest describing changes captured from a dirty failed/timed-out worktree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactManifest {
    pub job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_id: Option<String>,
    pub base_head: String,
    pub failure_reason: String,
    pub captured_at_ms: u64,
    pub dirty: bool,
    pub changed_files: Vec<ArtifactFileStat>,
    pub total_bytes: u64,
}

/// Summary metrics returned by [`sweep_dirty_failed_worktrees_lru`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirtyRetentionSweepReport {
    pub expired_removed: usize,
    pub lru_count_removed: usize,
    pub lru_bytes_removed: usize,
    pub remaining_trees: usize,
    pub remaining_bytes: u64,
}

impl DirtyRetentionSweepReport {
    pub fn total_removed(&self) -> usize {
        self.expired_removed
            .saturating_add(self.lru_count_removed)
            .saturating_add(self.lru_bytes_removed)
    }
}

/// Return `true` when a failed worktree should be retained under the 24h dirty-artifact policy.
///
/// Clean/empty failed trees (`dirty == false`) ALWAYS return `false` so they are released
/// immediately without consuming disk or 30m retention slots.
pub fn should_retain_failed_worktree(dirty: bool, retain_dirty_enabled: bool) -> bool {
    dirty && retain_dirty_enabled
}

/// Return the retention TTL in milliseconds for a failed worktree, or `None` to release immediately.
///
/// - `dirty == false` -> `None` (release immediately)
/// - `dirty == true && retain_dirty_enabled` -> `Some(DIRTY_FAILED_RETENTION_TTL_MS)` (24h)
/// - `dirty == true && !retain_dirty_enabled` -> `Some(DEFAULT_FAILED_WORKTREE_TTL_MS)` (legacy 30m)
pub fn failed_worktree_retention_ttl_ms(dirty: bool, retain_dirty_enabled: bool) -> Option<u64> {
    if !dirty {
        return None;
    }
    if retain_dirty_enabled {
        Some(DIRTY_FAILED_RETENTION_TTL_MS)
    } else {
        Some(DEFAULT_FAILED_WORKTREE_TTL_MS)
    }
}

/// Conservatively check whether `worktree_path` has uncommitted changes or untracked files.
pub fn is_worktree_dirty(worktree_path: &Path) -> bool {
    match git_raw_utf8(
        worktree_path,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    ) {
        Ok(out) => !out.is_empty(),
        Err(_) => true,
    }
}

fn git_raw_utf8(worktree_path: &Path, args: &[&str]) -> Result<String, PoolError> {
    let bytes = axon_store::worktree_git::git_bytes(worktree_path, args)
        .map_err(|e| PoolError::Worktree(format!("git {} failed: {e}", args.join(" "))))?;
    String::from_utf8(bytes).map_err(|_| {
        PoolError::Worktree(format!("git {} returned non-UTF-8 output", args.join(" ")))
    })
}

/// Collect an [`ArtifactManifest`] describing modified, deleted, and untracked files in `worktree_path`.
pub fn collect_artifact_manifest(
    worktree_path: &Path,
    job_id: &str,
    slot_id: Option<&str>,
    base_head: &str,
    failure_reason: &str,
    captured_at_ms: u64,
) -> Result<ArtifactManifest, PoolError> {
    let raw_status = git_raw_utf8(
        worktree_path,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )?;

    let numstat = read_numstat_map(worktree_path);
    let mut changed_files = Vec::new();
    let mut total_bytes = 0u64;

    for entry in raw_status.split_terminator('\0') {
        if entry.len() < 4 || entry.as_bytes()[2] != b' ' {
            continue;
        }
        let code = &entry[..2];
        let rel = &entry[3..];
        let full = worktree_path.join(rel);
        let (size_bytes, is_regular) = match fs::symlink_metadata(&full) {
            Ok(meta) if meta.is_file() && !meta.file_type().is_symlink() => (meta.len(), true),
            _ => (0, false),
        };
        let (added_lines, deleted_lines) = if let Some(&counts) = numstat.get(rel) {
            counts
        } else if code == "??" && is_regular && size_bytes <= MAX_LINE_COUNT_FILE_BYTES {
            (count_file_lines(&full), 0)
        } else {
            (0, 0)
        };
        total_bytes = total_bytes.saturating_add(size_bytes);
        changed_files.push(ArtifactFileStat {
            path: rel.replace('\\', "/"),
            added_lines,
            deleted_lines,
            size_bytes,
        });
    }
    changed_files.sort_by(|a, b| a.path.cmp(&b.path));

    let head_advanced = axon_store::worktree_git::git_text(worktree_path, &["rev-parse", "HEAD"])
        .ok()
        .is_some_and(|h| !base_head.trim().is_empty() && h.trim() != base_head.trim());

    Ok(ArtifactManifest {
        job_id: job_id.to_string(),
        slot_id: slot_id.map(str::to_string),
        base_head: base_head.to_string(),
        failure_reason: failure_reason.to_string(),
        captured_at_ms,
        dirty: !changed_files.is_empty() || head_advanced,
        changed_files,
        total_bytes,
    })
}

/// Write `manifest` as `axon-artifact-manifest.json` inside `worktree_path.parent()`.
pub fn write_artifact_manifest(
    worktree_path: &Path,
    manifest: &ArtifactManifest,
) -> Result<PathBuf, PoolError> {
    let parent = worktree_path
        .parent()
        .ok_or_else(|| PoolError::Worktree("worktree path has no wrapper parent dir".into()))?;
    write_artifact_manifest_to_dir(parent, manifest)
}

/// Write `manifest` as `axon-artifact-manifest.json` directly inside `target_dir`.
pub fn write_artifact_manifest_to_dir(
    target_dir: &Path,
    manifest: &ArtifactManifest,
) -> Result<PathBuf, PoolError> {
    fs::create_dir_all(target_dir)?;
    let path = target_dir.join(ARTIFACT_MANIFEST_FILE);
    let bytes = serde_json::to_vec_pretty(manifest)?;
    fs::write(&path, bytes)?;
    Ok(path)
}

/// Read `axon-artifact-manifest.json` from `worktree_path.parent()`, if present and valid.
pub fn read_artifact_manifest(worktree_path: &Path) -> Option<ArtifactManifest> {
    let parent = worktree_path.parent()?;
    let bytes = fs::read(parent.join(ARTIFACT_MANIFEST_FILE)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Apply P0-05 retention policy after a failed/timed-out writer attempt.
///
/// - When `dirty == false`: clears any `retained_failed_until_ms` stamp and returns `None`
///   so the caller immediately releases the clean worktree.
/// - When `dirty == true`: writes `axon-artifact-manifest.json`, computes the retention deadline
///   (24h when `retain_dirty_enabled` is true, 30m legacy fallback otherwise), updates the owner
///   stamp if present, and returns `Some(until_ms)`.
#[allow(clippy::too_many_arguments)]
pub fn apply_failed_worktree_retention(
    worktree_path: &Path,
    job_id: &str,
    slot_id: Option<&str>,
    base_head: &str,
    failure_reason: &str,
    dirty: bool,
    retain_dirty_enabled: bool,
    now_ms: u64,
) -> Option<u64> {
    let Some(ttl_ms) = failed_worktree_retention_ttl_ms(dirty, retain_dirty_enabled) else {
        update_stamp_retention(worktree_path, None);
        return None;
    };
    let manifest = collect_artifact_manifest(
        worktree_path,
        job_id,
        slot_id,
        base_head,
        failure_reason,
        now_ms,
    )
    .unwrap_or_else(|_| ArtifactManifest {
        job_id: job_id.to_string(),
        slot_id: slot_id.map(str::to_string),
        base_head: base_head.to_string(),
        failure_reason: failure_reason.to_string(),
        captured_at_ms: now_ms,
        dirty: true,
        changed_files: Vec::new(),
        total_bytes: 0,
    });
    if !manifest.dirty && !dirty {
        update_stamp_retention(worktree_path, None);
        return None;
    }
    let _ = write_artifact_manifest(worktree_path, &manifest);
    let until_ms = now_ms.saturating_add(ttl_ms);
    update_stamp_retention(worktree_path, Some(until_ms));
    Some(until_ms)
}

/// Recursively compute regular file bytes inside `root`, skipping symlinks/reparse points.
pub fn dir_size_bytes(root: &Path) -> u64 {
    let Ok(meta) = fs::symlink_metadata(root) else {
        return 0;
    };
    if is_symlink_or_reparse(&meta) {
        return 0;
    }
    if meta.is_file() {
        return meta.len();
    }
    if !meta.is_dir() {
        return 0;
    }
    let mut total = 0u64;
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    for entry in entries.filter_map(Result::ok) {
        total = total.saturating_add(dir_size_bytes(&entry.path()));
    }
    total
}

struct FailedTreeCandidate {
    wrapper: PathBuf,
    stamp: WorktreeOwnerStamp,
    until_ms: u64,
    mtime_ms: u64,
    size_bytes: u64,
}

/// Evict expired failed worktrees and enforce `(max_trees, max_bytes)` LRU limits.
///
/// Strictly skips directories without an owner stamp, `retained_completed` trees, and active
/// worktrees (`retained_failed_until_ms == None`).
pub fn sweep_dirty_failed_worktrees_lru(
    worktree_base_dir: &Path,
    now_ms: u64,
    max_trees: usize,
    max_bytes: u64,
) -> DirtyRetentionSweepReport {
    let mut report = DirtyRetentionSweepReport::default();
    let Ok(entries) = fs::read_dir(worktree_base_dir) else {
        return report;
    };
    let mut survivors: Vec<FailedTreeCandidate> = Vec::new();
    for entry in entries.filter_map(Result::ok) {
        let wrapper = entry.path();
        if !wrapper.is_dir() {
            continue;
        }
        let Ok(raw) = fs::read(wrapper.join(WORKTREE_OWNER_STAMP_FILE)) else {
            continue;
        };
        let Ok(stamp) = serde_json::from_slice::<WorktreeOwnerStamp>(&raw) else {
            continue;
        };
        if stamp.retained_completed {
            continue;
        }
        let Some(until_ms) = stamp.retained_failed_until_ms else {
            continue;
        };
        if until_ms <= now_ms {
            if remove_failed_worktree(&wrapper, &stamp) {
                report.expired_removed += 1;
            }
            continue;
        }
        let mtime_ms = wrapper_mtime_ms(&wrapper);
        let size_bytes = dir_size_bytes(&wrapper);
        survivors.push(FailedTreeCandidate {
            wrapper,
            stamp,
            until_ms,
            mtime_ms,
            size_bytes,
        });
    }

    survivors.sort_by(|a, b| {
        a.until_ms
            .cmp(&b.until_ms)
            .then_with(|| a.mtime_ms.cmp(&b.mtime_ms))
            .then_with(|| a.stamp.created_at_ms.cmp(&b.stamp.created_at_ms))
            .then_with(|| a.wrapper.cmp(&b.wrapper))
    });

    let mut total_bytes: u64 = survivors
        .iter()
        .fold(0u64, |acc, c| acc.saturating_add(c.size_bytes));
    let mut remaining_count = survivors.len();

    for cand in survivors {
        let over_count = remaining_count > max_trees;
        let over_bytes = total_bytes > max_bytes;
        if !over_count && !over_bytes {
            break;
        }
        if remove_failed_worktree(&cand.wrapper, &cand.stamp) {
            if over_count {
                report.lru_count_removed += 1;
            } else {
                report.lru_bytes_removed += 1;
            }
            remaining_count = remaining_count.saturating_sub(1);
            total_bytes = total_bytes.saturating_sub(cand.size_bytes);
        }
    }

    report.remaining_trees = remaining_count;
    report.remaining_bytes = total_bytes;
    report
}

fn update_stamp_retention(worktree_path: &Path, until_ms: Option<u64>) {
    let Some(parent) = worktree_path.parent() else {
        return;
    };
    let stamp_path = parent.join(WORKTREE_OWNER_STAMP_FILE);
    let Ok(raw) = fs::read(&stamp_path) else {
        return;
    };
    let Ok(mut stamp) = serde_json::from_slice::<WorktreeOwnerStamp>(&raw) else {
        return;
    };
    if stamp.retained_completed {
        return;
    }
    stamp.retained_failed_until_ms = until_ms;
    if let Ok(bytes) = serde_json::to_vec_pretty(&stamp) {
        let _ = fs::write(&stamp_path, bytes);
    }
}

fn remove_failed_worktree(wrapper: &Path, stamp: &WorktreeOwnerStamp) -> bool {
    let wt_dir = Path::new(&stamp.worktree_path);
    let repo_root = Path::new(&stamp.repo_root);
    if wt_dir.exists()
        && repo_root.exists()
        && let Ok(wt_str) = dos_git_path(wt_dir)
    {
        let _ = axon_store::worktree_git::git_text(
            repo_root,
            &["worktree", "remove", "--force", &wt_str],
        );
        let _ = axon_store::worktree_git::git_text(repo_root, &["worktree", "prune"]);
    }
    fs::remove_dir_all(wrapper).is_ok()
}

fn read_numstat_map(worktree_path: &Path) -> BTreeMap<String, (u64, u64)> {
    let mut map = BTreeMap::new();
    let Ok(raw) = git_raw_utf8(
        worktree_path,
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
    ) else {
        return map;
    };
    for rec in raw.split_terminator('\0') {
        let mut fields = rec.splitn(3, '\t');
        let (Some(added), Some(deleted), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let a = added.parse::<u64>().unwrap_or(0);
        let d = deleted.parse::<u64>().unwrap_or(0);
        map.insert(path.to_string(), (a, d));
    }
    map
}

fn count_file_lines(path: &Path) -> u64 {
    let Ok(bytes) = fs::read(path) else {
        return 0;
    };
    if bytes.is_empty() {
        return 0;
    }
    let newlines = bytes.iter().filter(|&&b| b == b'\n').count() as u64;
    if bytes.last() == Some(&b'\n') {
        newlines
    } else {
        newlines + 1
    }
}

fn wrapper_mtime_ms(path: &Path) -> u64 {
    fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn is_symlink_or_reparse(meta: &fs::Metadata) -> bool {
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
