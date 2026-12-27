//! Pooled build-cache (`CARGO_TARGET_DIR`) slots and read-only `node_modules` junction helpers.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use axon_core::sha256_hex;
#[cfg(windows)]
use axon_store::worktree_git::dos_git_path;
use axon_store::worktree_git::normalize_fs_path;

use axon_pool_transport::PoolError;

/// Subdirectory under the Axon state directory that stores pooled build-cache slots.
pub const BUILD_CACHE_DIR_NAME: &str = "build-cache";

/// Return `<state_dir>/build-cache`.
pub fn default_build_cache_dir(state_dir: &Path) -> PathBuf {
    state_dir.join(BUILD_CACHE_DIR_NAME)
}

fn is_windows_drive_segment(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

fn normalize_cache_key_path(repo_root: &Path) -> String {
    let raw = normalize_fs_path(repo_root);
    let (prefix, rest) = if let Some(tail) = raw.strip_prefix("//") {
        ("//", tail)
    } else if let Some(tail) = raw.strip_prefix('/') {
        ("/", tail)
    } else {
        ("", raw.as_str())
    };

    let mut segments: Vec<&str> = Vec::new();
    for part in rest.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                let min_depth = if prefix == "//" {
                    2
                } else if segments
                    .first()
                    .is_some_and(|s| is_windows_drive_segment(s))
                {
                    1
                } else {
                    0
                };
                if segments.len() > min_depth && segments.last() != Some(&"..") {
                    segments.pop();
                } else if prefix.is_empty() && min_depth == 0 {
                    segments.push("..");
                }
            }
            _ => segments.push(part),
        }
    }

    if prefix == "/" && segments.is_empty() {
        String::new()
    } else {
        format!("{prefix}{}", segments.join("/"))
    }
}

/// Return a stable 16-hex-char cache key derived from the normalized repository root path.
pub fn repo_cache_hash(repo_root: &Path) -> String {
    let normalized = normalize_cache_key_path(repo_root);
    let digest = sha256_hex(normalized.as_bytes());
    digest[..16.min(digest.len())].to_string()
}

#[derive(Debug)]
struct SlotState {
    free_slots: Vec<bool>,
}

/// Bounded pool of reusable Cargo build-cache slots partitioned per repository hash.
#[derive(Debug)]
pub struct BuildCachePool {
    base_dir: PathBuf,
    slot_count: usize,
    state: Mutex<SlotState>,
    cv: Condvar,
}

impl BuildCachePool {
    /// Create a new pool rooted at `base_dir` with at least one slot.
    pub fn new(base_dir: PathBuf, slot_count: usize) -> Self {
        let clamped = slot_count.max(1);
        Self {
            base_dir,
            slot_count: clamped,
            state: Mutex::new(SlotState {
                free_slots: vec![true; clamped],
            }),
            cv: Condvar::new(),
        }
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn slot_count(&self) -> usize {
        self.slot_count
    }

    /// Compute `<base_dir>/<repo_hash>/slot-<slot_index>`.
    pub fn slot_dir(&self, repo_root: &Path, slot_index: usize) -> PathBuf {
        self.base_dir
            .join(repo_cache_hash(repo_root))
            .join(format!("slot-{slot_index}"))
    }

    /// Return the number of slots currently checked out.
    pub fn in_use_count(&self) -> usize {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.free_slots.iter().filter(|&&free| !free).count()
    }

    /// Attempt to claim a free build-cache slot immediately without blocking.
    pub fn try_acquire(
        &self,
        repo_root: &Path,
    ) -> Result<Option<BuildCacheSlotGuard<'_>>, PoolError> {
        let slot_index = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            Self::take_free_slot(&mut state)
        };
        slot_index
            .map(|idx| self.prepare_guard(repo_root, idx))
            .transpose()
    }

    /// Block until a slot is free, create its target directory, and return a guard.
    pub fn acquire(&self, repo_root: &Path) -> Result<BuildCacheSlotGuard<'_>, PoolError> {
        let slot_index = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Some(idx) = Self::take_free_slot(&mut state) {
                    break idx;
                }
                state = self.cv.wait(state).unwrap_or_else(|e| e.into_inner());
            }
        };
        self.prepare_guard(repo_root, slot_index)
    }

    /// Wait up to `timeout` for a free build-cache slot, returning `Ok(None)` on timeout.
    pub fn acquire_timeout(
        &self,
        repo_root: &Path,
        timeout: Duration,
    ) -> Result<Option<BuildCacheSlotGuard<'_>>, PoolError> {
        let start = Instant::now();
        let slot_index = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Some(idx) = Self::take_free_slot(&mut state) {
                    break Some(idx);
                }
                let Some(rem) = timeout
                    .checked_sub(start.elapsed())
                    .filter(|d| !d.is_zero())
                else {
                    break None;
                };
                let (next, res) = self
                    .cv
                    .wait_timeout(state, rem)
                    .unwrap_or_else(|e| e.into_inner());
                state = next;
                if let Some(idx) = Self::take_free_slot(&mut state) {
                    break Some(idx);
                }
                if res.timed_out() {
                    break None;
                }
            }
        };
        slot_index
            .map(|idx| self.prepare_guard(repo_root, idx))
            .transpose()
    }

    fn take_free_slot(state: &mut SlotState) -> Option<usize> {
        let idx = state.free_slots.iter().position(|&free| free)?;
        state.free_slots[idx] = false;
        Some(idx)
    }

    fn prepare_guard(
        &self,
        repo_root: &Path,
        slot_index: usize,
    ) -> Result<BuildCacheSlotGuard<'_>, PoolError> {
        let guard = BuildCacheSlotGuard {
            pool: self,
            slot_index,
            cargo_target_dir: self.slot_dir(repo_root, slot_index),
            released: false,
        };
        fs::create_dir_all(&guard.cargo_target_dir)?;
        Ok(guard)
    }
}

/// RAII lease for one build-cache slot; releases the slot back to its pool on drop.
#[derive(Debug)]
pub struct BuildCacheSlotGuard<'a> {
    pool: &'a BuildCachePool,
    slot_index: usize,
    cargo_target_dir: PathBuf,
    released: bool,
}

impl BuildCacheSlotGuard<'_> {
    pub fn slot_index(&self) -> usize {
        self.slot_index
    }

    pub fn cargo_target_dir(&self) -> &Path {
        &self.cargo_target_dir
    }
}

impl Drop for BuildCacheSlotGuard<'_> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = state.free_slots.get_mut(self.slot_index)
            && !*slot
        {
            *slot = true;
            self.pool.cv.notify_one();
        }
    }
}

/// Return `true` if `path` is a symlink or (on Windows) an NTFS reparse point / junction.
pub fn is_reparse_or_symlink(path: &Path) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
    }
    #[cfg(not(windows))]
    {
        false
    }
}

/// Attach `<repo_root>/node_modules` into `<worktree_path>/node_modules` as a junction (Windows)
/// or symlink (Unix). Returns `Ok(false)` if the source is absent or the destination exists.
pub fn attach_readonly_node_modules(
    repo_root: &Path,
    worktree_path: &Path,
) -> Result<bool, PoolError> {
    let src = repo_root.join("node_modules");
    let dst = worktree_path.join("node_modules");
    if !src.is_dir() || dst.exists() || is_reparse_or_symlink(&dst) {
        return Ok(false);
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use std::process::{Command, Stdio};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let dos_wt_nm = dos_git_path(&dst)
            .map_err(|e| PoolError::Worktree(format!("invalid worktree node_modules path: {e}")))?;
        let dos_repo_nm = dos_git_path(&src)
            .map_err(|e| PoolError::Worktree(format!("invalid repo node_modules path: {e}")))?;
        let out = Command::new("cmd")
            .args(["/C", "mklink", "/J", &dos_wt_nm, &dos_repo_nm])
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::null())
            .output()?;
        if !out.status.success() {
            return Err(PoolError::Worktree(format!(
                "mklink /J failed (code {:?}): {}",
                out.status.code(),
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(true)
    }

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&src, &dst)?;
        Ok(true)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (&src, &dst);
        Ok(false)
    }
}

/// Detach `<worktree_path>/node_modules` only when it is a symlink or NTFS junction.
/// Never deletes a real directory.
pub fn detach_readonly_node_modules(worktree_path: &Path) -> Result<bool, PoolError> {
    let dst = worktree_path.join("node_modules");
    if !is_reparse_or_symlink(&dst) {
        return Ok(false);
    }
    #[cfg(windows)]
    {
        fs::remove_dir(&dst)?;
        Ok(true)
    }
    #[cfg(unix)]
    {
        fs::remove_file(&dst)?;
        Ok(true)
    }
    #[cfg(not(any(windows, unix)))]
    {
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn slot_checkout_return_and_in_use_count() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let base = default_build_cache_dir(tmp.path());
        let repo = tmp.path().join("repo");
        fs::create_dir_all(&repo).expect("create repo");
        let pool = Arc::new(BuildCachePool::new(base.clone(), 2));
        assert_eq!(
            (pool.base_dir(), pool.slot_count(), pool.in_use_count()),
            (base.as_path(), 2, 0)
        );

        let g0 = pool
            .try_acquire(&repo)
            .expect("try_acquire")
            .expect("slot 0");
        let g1 = pool.acquire(&repo).expect("acquire 1");
        assert_eq!(
            (g0.slot_index(), g1.slot_index(), pool.in_use_count()),
            (0, 1, 2)
        );
        assert!(g0.cargo_target_dir().is_dir());
        assert_eq!(g1.cargo_target_dir(), pool.slot_dir(&repo, 1).as_path());
        assert!(pool.try_acquire(&repo).expect("full").is_none());
        assert!(
            pool.acquire_timeout(&repo, Duration::from_millis(15))
                .expect("timeout")
                .is_none()
        );

        let (pool_c, repo_c) = (Arc::clone(&pool), repo.clone());
        let waiter = thread::spawn(move || {
            pool_c
                .acquire_timeout(&repo_c, Duration::from_secs(2))
                .expect("wait")
                .expect("slot")
                .slot_index()
        });
        thread::sleep(Duration::from_millis(20));
        drop(g0);
        assert_eq!(waiter.join().expect("join"), 0);
        assert_eq!(pool.in_use_count(), 1);
        drop(g1);
        assert_eq!(pool.in_use_count(), 0);
        assert_eq!(BuildCachePool::new(base, 0).slot_count(), 1);
    }

    #[test]
    fn repo_cache_hash_is_stable_16_hex() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let h1 = repo_cache_hash(tmp.path());
        let h2 = repo_cache_hash(&tmp.path().join("."));
        assert_eq!(h1.len(), 16);
        assert!(h1.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(h1, h2);
    }

    #[test]
    fn repo_cache_hash_is_deterministic_across_normalized_and_nonexistent_path_variants() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let repo = tmp.path().join("repo");
        fs::create_dir_all(repo.join("nested")).expect("create repo/nested");

        let expected = repo_cache_hash(&repo);
        assert_eq!(expected.len(), 16);
        assert!(
            expected
                .chars()
                .all(|c| c.is_ascii_digit() || matches!(c, 'a'..='f'))
        );
        for variant in [
            repo.clone(),
            repo.join("."),
            repo.join("nested").join(".."),
            PathBuf::from(format!("{}/", repo.display())),
        ] {
            assert_eq!(repo_cache_hash(&variant), expected);
        }

        let missing = tmp.path().join("missing-repo");
        let missing_expected = repo_cache_hash(&missing);
        assert_eq!(missing_expected.len(), 16);
        for variant in [
            missing.join("."),
            tmp.path()
                .join(".")
                .join("missing-repo")
                .join("sub")
                .join(".."),
            PathBuf::from(format!("{}///.", missing.display())),
        ] {
            assert_eq!(repo_cache_hash(&variant), missing_expected);
        }
        assert_ne!(expected, missing_expected);
    }

    #[test]
    fn release_and_reacquire_is_idempotent_across_normalized_repo_paths() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let base = default_build_cache_dir(tmp.path());
        let repo = tmp.path().join("repo");
        fs::create_dir_all(repo.join("sub")).expect("create repo/sub");

        let pool = BuildCachePool::new(base, 1);
        let expected_dir = pool.slot_dir(&repo, 0);

        let variants = [
            repo.clone(),
            repo.join("."),
            repo.join("sub").join(".."),
            PathBuf::from(format!("{}/", repo.display())),
        ];

        for (round, variant) in variants.iter().enumerate() {
            assert_eq!(pool.in_use_count(), 0);
            let guard = match round % 3 {
                0 => pool
                    .try_acquire(variant)
                    .expect("try_acquire")
                    .expect("slot 0"),
                1 => pool.acquire(variant).expect("acquire"),
                _ => pool
                    .acquire_timeout(variant, Duration::from_millis(50))
                    .expect("acquire_timeout")
                    .expect("slot 0"),
            };
            assert_eq!(guard.slot_index(), 0);
            assert_eq!(guard.cargo_target_dir(), expected_dir.as_path());
            assert!(guard.cargo_target_dir().is_dir());
            assert_eq!(pool.in_use_count(), 1);
            drop(guard);
            assert_eq!(pool.in_use_count(), 0);
        }

        let blocked_base = tmp.path().join("blocked-base-file");
        fs::write(&blocked_base, b"not a directory").expect("write file");
        let blocked_pool = BuildCachePool::new(blocked_base, 1);
        assert!(blocked_pool.try_acquire(&repo).is_err());
        assert_eq!(
            blocked_pool.in_use_count(),
            0,
            "failed prepare_guard must release slot back to pool"
        );
    }

    #[test]
    fn attach_and_detach_node_modules_roundtrip_and_safety() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (repo, wt) = (tmp.path().join("repo"), tmp.path().join("wt"));
        fs::create_dir_all(&repo).expect("repo");
        fs::create_dir_all(&wt).expect("wt");

        assert!(!attach_readonly_node_modules(&repo, &wt).expect("absent"));
        assert!(!detach_readonly_node_modules(&wt).expect("nothing"));

        let pkg = repo.join("node_modules").join("demo");
        fs::create_dir_all(&pkg).expect("node_modules");
        assert!(attach_readonly_node_modules(&repo, &wt).expect("attach"));
        assert!(is_reparse_or_symlink(&wt.join("node_modules")));
        assert!(wt.join("node_modules").join("demo").is_dir());
        assert!(!attach_readonly_node_modules(&repo, &wt).expect("already attached"));

        assert!(detach_readonly_node_modules(&wt).expect("detach"));
        assert!(!wt.join("node_modules").exists());
        assert!(pkg.is_dir(), "target node_modules must remain intact");

        fs::create_dir_all(wt.join("node_modules")).expect("real dir");
        assert!(!detach_readonly_node_modules(&wt).expect("must not remove real dir"));
        assert!(wt.join("node_modules").is_dir());
    }
}
